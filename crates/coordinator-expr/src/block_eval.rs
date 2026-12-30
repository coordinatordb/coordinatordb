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

mod arrays;
mod string_filter;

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

#[inline]
fn flip_comparison(op: ComparisonOp) -> ComparisonOp {
    match op {
        ComparisonOp::Equals => ComparisonOp::Equals,
        ComparisonOp::NotEquals => ComparisonOp::NotEquals,
        ComparisonOp::Less => ComparisonOp::Greater,
        ComparisonOp::LessOrEquals => ComparisonOp::GreaterOrEquals,
        ComparisonOp::Greater => ComparisonOp::Less,
        ComparisonOp::GreaterOrEquals => ComparisonOp::LessOrEquals,
    }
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

#[inline(always)]
fn eval_f64_cmp(v: f64, op: ComparisonOp, t: f64) -> bool {
    match op {
        ComparisonOp::Equals => v == t,
        ComparisonOp::NotEquals => v != t,
        ComparisonOp::Less => v < t,
        ComparisonOp::LessOrEquals => v <= t,
        ComparisonOp::Greater => v > t,
        ComparisonOp::GreaterOrEquals => v >= t,
    }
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

#[inline]
fn decimal_digits_u64(v: u64) -> u64 {
    if v < 10 {
        1
    } else if v < 100 {
        2
    } else if v < 1_000 {
        3
    } else if v < 10_000 {
        4
    } else if v < 100_000 {
        5
    } else if v < 1_000_000 {
        6
    } else if v < 10_000_000 {
        7
    } else if v < 100_000_000 {
        8
    } else if v < 1_000_000_000 {
        9
    } else {
        u64::from(v.ilog10()) + 1
    }
}

fn flatten_concat_parts<'a>(expr: &'a EvalExpr, out: &mut Vec<&'a EvalExpr>) -> bool {
    match expr {
        EvalExpr::Concat { left, right } => {
            if !flatten_concat_parts(left, out) {
                out.push(left);
            }
            if !flatten_concat_parts(right, out) {
                out.push(right);
            }
            true
        }
        EvalExpr::Func { kernel, args, .. }
            if kernel.signature().is_some_and(|(name, types, _)| {
                name.eq_ignore_ascii_case("concat")
                    && types.iter().all(DataType::is_string_or_fixed_string)
            }) =>
        {
            for arg in args {
                if !flatten_concat_parts(arg, out) {
                    out.push(arg);
                }
            }
            true
        }
        _ => false,
    }
}

/**
 * Count bytes (`utf8 == false`) or UTF-8 characters (`utf8 == true`) across a `concat(...)` or
 * `||` expression without materializing the concatenated string.
 *
 * For `utf8 == true`, every fragment must independently be valid UTF-8 so malformed bytes
 * cannot merge across a boundary into a valid scalar.
 */
fn concat_string_lengths(expr: &EvalExpr, block: &Block, utf8: bool) -> Result<Option<Column>> {
    let mut parts = Vec::new();
    if !flatten_concat_parts(expr, &mut parts) || parts.is_empty() {
        return Ok(None);
    }
    let rows = block.rows();
    let mut lengths = vec![0u64; rows];
    let mut constant = 0u64;
    for input in parts {
        match input {
            EvalExpr::Literal(value) => {
                let Some(bytes) = value.as_bytes() else {
                    return Ok(None);
                };
                if utf8 {
                    let Ok(text) = std::str::from_utf8(bytes) else {
                        return Ok(None);
                    };
                    constant += text.chars().count() as u64;
                } else {
                    constant += bytes.len() as u64;
                }
            }
            EvalExpr::Column(register) => {
                let column = block.column(*register)?;
                if !utf8 && let DataType::FixedString(width) = column.data_type() {
                    constant += *width as u64;
                    continue;
                }
                if !utf8 {
                    if let Some((buffer, selection)) = column.buffer()
                        && let view = buffer.view()
                        && view.nulls.is_none()
                        && let ColumnView::Strings { ends, .. } = view.values
                    {
                        match (selection, ends) {
                            (RowSelection::All, coordinator_columns::OffsetsView::U32(e)) => {
                                let mut prev = 0u32;
                                for (total, &end) in lengths.iter_mut().zip(e) {
                                    *total += u64::from(end - prev);
                                    prev = end;
                                }
                                continue;
                            }
                            (RowSelection::All, coordinator_columns::OffsetsView::U64(e)) => {
                                let mut prev = 0u64;
                                for (total, &end) in lengths.iter_mut().zip(e) {
                                    *total += end - prev;
                                    prev = end;
                                }
                                continue;
                            }
                            _ => {}
                        }
                    }
                    if let Some(values) = column.map_string_cycles(|_, s| Ok(s.len() as u64))? {
                        for (total, value) in lengths.iter_mut().zip(values) {
                            *total += value;
                        }
                    } else {
                        let read = column.string_reader();
                        for (row, total) in lengths.iter_mut().enumerate() {
                            let Some(s) = read(row) else {
                                return Ok(None);
                            };
                            *total += s.len() as u64;
                        }
                    }
                } else {
                    let count = |s: &[u8]| {
                        std::str::from_utf8(s)
                            .ok()
                            .map(|s| s.chars().count() as u64)
                    };
                    if let Some(values) = column.map_string_cycles(|_, s| Ok(count(s)))? {
                        for (total, value) in lengths.iter_mut().zip(values) {
                            let Some(value) = value else { return Ok(None) };
                            *total += value;
                        }
                    } else {
                        let read = column.string_reader();
                        for (row, total) in lengths.iter_mut().enumerate() {
                            let Some(value) = read(row).and_then(count) else {
                                return Ok(None);
                            };
                            *total += value;
                        }
                    }
                }
            }
            EvalExpr::Cast { caster, operand }
                if matches!(caster.result_type(), DataType::String) =>
            {
                let EvalExpr::Column(register) = operand.as_ref() else {
                    return Ok(None);
                };
                let column = block.column(*register)?;
                if !matches!(
                    column.data_type(),
                    DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
                ) {
                    return Ok(None);
                }
                let Some(native) = uint_input(column) else {
                    return Ok(None);
                };
                add_uint_decimal_digits(native, &mut lengths);
            }
            EvalExpr::Func { kernel, args, .. } => {
                let is_to_string_uint = kernel.signature().is_some_and(|(name, types, _)| {
                    name.eq_ignore_ascii_case("to_string")
                        && matches!(
                            types,
                            [DataType::UInt8
                                | DataType::UInt16
                                | DataType::UInt32
                                | DataType::UInt64]
                        )
                });
                if is_to_string_uint {
                    let [arg] = args.as_slice() else {
                        return Ok(None);
                    };
                    let owned;
                    let column = match arg {
                        EvalExpr::Column(register) => block.column(*register)?,
                        other => {
                            let Some(col) = eval_simple_uint_mod_column(other, block) else {
                                return Ok(None);
                            };
                            owned = col;
                            &owned
                        }
                    };
                    let Some(native) = uint_input(column) else {
                        return Ok(None);
                    };
                    add_uint_decimal_digits(native, &mut lengths);
                } else if !utf8
                    && kernel.signature().is_some_and(|(name, types, _)| {
                        name.eq_ignore_ascii_case("to_fixed_string")
                            && types.len() == 2
                            && types[0].is_string_or_fixed_string()
                    })
                    && let [EvalExpr::Column(register), EvalExpr::Literal(width_lit)] =
                        args.as_slice()
                    && let Some(width) = match width_lit {
                        Value::UInt64(w) if *w > 0 && *w <= usize::MAX as u64 => Some(*w as usize),
                        Value::Int64(w) if *w > 0 => Some(*w as usize),
                        _ => None,
                    }
                {
                    let column = block.column(*register)?;
                    let all_fit = if let Some(fits) =
                        column.map_string_cycles(|_, s| Ok(s.len() <= width))?
                    {
                        fits.into_iter().all(|ok| ok)
                    } else {
                        let read = column.string_reader();
                        (0..rows).all(|r| read(r).is_some_and(|s| s.len() <= width))
                    };
                    if !all_fit {
                        return Ok(None);
                    }
                    constant += width as u64;
                } else {
                    return Ok(None);
                }
            }
            _ => return Ok(None),
        }
    }
    if constant != 0 {
        for total in &mut lengths {
            *total += constant;
        }
    }
    Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u64(lengths)))))
}

fn add_uint_decimal_digits(input: UIntInput<'_>, out: &mut [u64]) {
    macro_rules! add_slice {
        ($slice:expr, $sel:expr) => {
            if let Some(dense) = $sel.contiguous($slice) {
                for (total, &v) in out.iter_mut().zip(dense) {
                    *total += decimal_digits_u64(u64::from(v));
                }
            } else {
                for (row, total) in out.iter_mut().enumerate() {
                    *total += decimal_digits_u64(u64::from($slice[$sel.source_row(row)]));
                }
            }
        };
    }
    match input {
        UIntInput::Buffer(s, sel) => add_slice!(s, sel),
        UIntInput::Constant(v) => {
            let d = decimal_digits_u64(v);
            for total in out {
                *total += d;
            }
        }
        UIntInput::View(view, sel) => match view {
            ColumnView::UInt8(s) => add_slice!(s, sel),
            ColumnView::UInt16(s) => add_slice!(s, sel),
            ColumnView::UInt32(s) => add_slice!(s, sel),
            ColumnView::UInt64(s) => add_slice!(s, sel),
            _ => {
                for (row, total) in out.iter_mut().enumerate() {
                    if let Some(v) = view.as_u64(sel.source_row(row)) {
                        *total += decimal_digits_u64(v);
                    }
                }
            }
        },
    }
}

fn eval_simple_uint_mod_column(expr: &EvalExpr, block: &Block) -> Option<Column> {
    let EvalExpr::Arith {
        op: coordinator_types::ArithmeticOp::Modulo,
        left,
        right,
        ..
    } = expr
    else {
        return None;
    };
    let (EvalExpr::Column(reg), EvalExpr::Literal(Value::UInt64(divisor))) =
        (left.as_ref(), right.as_ref())
    else {
        return None;
    };
    let d = *divisor;
    if d == 0 {
        return None;
    }
    let col = block.column(*reg).ok()?;
    let (buf, sel) = col.buffer()?;
    let view = buf.view();
    if view.nulls.is_some() {
        return None;
    }
    let ColumnView::UInt64(vs) = view.values else {
        return None;
    };
    let dense = sel.contiguous(vs)?;
    let vals: Vec<u64> = dense.iter().map(|&v| v % d).collect();
    Some(Column::new(Arc::new(ColumnBuffer::from_u64(vals))))
}

/** Read a single field directly when the literal delimiters and the column values
 * prove that concatenation produces a valid JSON object with exactly that field. */
fn constructed_json_field(
    name: &str,
    inputs: &[EvalExpr],
    key: &[u8],
    block: &Block,
) -> Result<Option<Column>> {
    let [
        EvalExpr::Literal(Value::String(prefix)),
        value,
        EvalExpr::Literal(Value::String(suffix)),
    ] = inputs
    else {
        return Ok(None);
    };
    let quoted = name == "json_extract_string";
    let plain = |bytes: &[u8]| {
        bytes
            .iter()
            .all(|&b| (0x20..0x7f).contains(&b) && b != b'"' && b != b'\\')
    };
    let tail: &[u8] = if quoted { b"\":\"" } else { b"\":" };
    if !plain(key)
        || prefix
            .strip_prefix(b"{\"")
            .and_then(|s| s.strip_suffix(tail))
            != Some(key)
        || suffix.as_ref() != if quoted { b"\"}".as_slice() } else { b"}" }
    {
        return Ok(None);
    }
    if quoted {
        let EvalExpr::Column(r) = value else {
            return Ok(None);
        };
        let column = block.column(*r)?;
        if column.data_type() != &DataType::String {
            return Ok(None);
        }
        let read = column.string_reader();
        if (0..block.rows()).all(|row| read(row).is_some_and(plain)) {
            return Ok(Some(column.clone()));
        }
    } else if let EvalExpr::Func { kernel, args, .. } = value
        && let Some(("to_string", [DataType::Float64], _)) = kernel.signature()
        && let [EvalExpr::Column(r)] = args.as_slice()
        && let column = block.column(*r)?
        && let Some(values) = dense_f64(column)
    {
        // The native formatter round-trips finite numbers. Integral JSON tokens
        // in this range also convert exactly; unusual values use the full parser.
        if values
            .iter()
            .all(|v| v.abs() <= (1u64 << 53) as f64 && v.to_bits() != (-0.0f64).to_bits())
        {
            return Ok(Some(column.clone()));
        }
    }
    Ok(None)
}

enum JsonTemplatePart<'a> {
    Lit(&'a [u8]),
    IntSlot { expr: &'a EvalExpr, ty: DataType },
}

enum JsonTemplateNode<'a> {
    Object(Vec<(Vec<u8>, JsonTemplateNode<'a>)>),
    IntSlot { expr: &'a EvalExpr, ty: DataType },
}

fn flatten_json_concat<'a>(expr: &'a EvalExpr, out: &mut Vec<JsonTemplatePart<'a>>) -> bool {
    match expr {
        EvalExpr::Literal(Value::String(bytes)) => {
            out.push(JsonTemplatePart::Lit(bytes));
            true
        }
        EvalExpr::Concat { left, right } => {
            flatten_json_concat(left, out) && flatten_json_concat(right, out)
        }
        EvalExpr::Func { kernel, args, .. } => match kernel.signature() {
            Some(("concat", _, _)) => args.iter().all(|arg| flatten_json_concat(arg, out)),
            Some(("to_string", [arg_ty], _))
                if args.len() == 1
                    && !arg_ty.holds_null()
                    && matches!(
                        arg_ty,
                        DataType::UInt8
                            | DataType::UInt16
                            | DataType::UInt32
                            | DataType::UInt64
                            | DataType::Int8
                            | DataType::Int16
                            | DataType::Int32
                            | DataType::Int64
                    ) =>
            {
                out.push(JsonTemplatePart::IntSlot {
                    expr: &args[0],
                    ty: arg_ty.clone(),
                });
                true
            }
            _ => false,
        },
        _ => false,
    }
}

/**
 * Parse a static `concat(...)` JSON object template whose dynamic parts are non-null
 * `to_string(integer)` expressions. Rejects duplicate keys, escapes, or invalid syntax so
 * structural queries (`json_extract_int`, `json_has_path`) match the full JSON parser exactly.
 */
fn parse_json_int_template<'a>(expr: &'a EvalExpr) -> Option<JsonTemplateNode<'a>> {
    let mut parts = Vec::new();
    if !flatten_json_concat(expr, &mut parts) || parts.is_empty() {
        return None;
    }
    struct Cursor<'a, 'b> {
        parts: &'b [JsonTemplatePart<'a>],
        part_idx: usize,
        byte_idx: usize,
    }
    impl<'a, 'b> Cursor<'a, 'b> {
        fn skip_ws(&mut self) {
            while let Some(JsonTemplatePart::Lit(bytes)) = self.parts.get(self.part_idx) {
                while self.byte_idx < bytes.len()
                    && matches!(bytes[self.byte_idx], b' ' | b'\t' | b'\r' | b'\n')
                {
                    self.byte_idx += 1;
                }
                if self.byte_idx >= bytes.len() {
                    self.part_idx += 1;
                    self.byte_idx = 0;
                } else {
                    break;
                }
            }
        }
        fn next_byte(&mut self) -> Option<u8> {
            while let Some(JsonTemplatePart::Lit(bytes)) = self.parts.get(self.part_idx) {
                if self.byte_idx < bytes.len() {
                    let b = bytes[self.byte_idx];
                    self.byte_idx += 1;
                    if self.byte_idx >= bytes.len() {
                        self.part_idx += 1;
                        self.byte_idx = 0;
                    }
                    return Some(b);
                }
                self.part_idx += 1;
                self.byte_idx = 0;
            }
            None
        }
        fn peek_byte(&mut self) -> Option<u8> {
            self.skip_ws();
            match self.parts.get(self.part_idx) {
                Some(JsonTemplatePart::Lit(bytes)) => bytes.get(self.byte_idx).copied(),
                _ => None,
            }
        }
        fn parse_key(&mut self) -> Option<Vec<u8>> {
            self.skip_ws();
            if self.next_byte()? != b'"' {
                return None;
            }
            let mut key = Vec::new();
            loop {
                let b = self.next_byte()?;
                if b == b'"' {
                    std::str::from_utf8(&key).ok()?;
                    return Some(key);
                }
                if b == b'\\' || b < 0x20 {
                    return None;
                }
                key.push(b);
            }
        }
        fn parse_value(&mut self, depth: usize) -> Option<JsonTemplateNode<'a>> {
            if depth > 32 {
                return None;
            }
            self.skip_ws();
            match self.parts.get(self.part_idx)? {
                JsonTemplatePart::IntSlot { expr, ty } => {
                    let node = JsonTemplateNode::IntSlot {
                        expr,
                        ty: ty.clone(),
                    };
                    self.part_idx += 1;
                    self.byte_idx = 0;
                    Some(node)
                }
                JsonTemplatePart::Lit(_) => self.parse_object(depth + 1),
            }
        }
        fn parse_object(&mut self, depth: usize) -> Option<JsonTemplateNode<'a>> {
            self.skip_ws();
            if self.next_byte()? != b'{' {
                return None;
            }
            let mut entries: Vec<(Vec<u8>, JsonTemplateNode<'a>)> = Vec::new();
            if self.peek_byte() == Some(b'}') {
                self.next_byte();
                return Some(JsonTemplateNode::Object(entries));
            }
            loop {
                let key = self.parse_key()?;
                if entries.iter().any(|(existing, _)| existing == &key) {
                    return None;
                }
                self.skip_ws();
                if self.next_byte()? != b':' {
                    return None;
                }
                let val = self.parse_value(depth)?;
                entries.push((key, val));
                self.skip_ws();
                match self.next_byte()? {
                    b',' => continue,
                    b'}' => return Some(JsonTemplateNode::Object(entries)),
                    _ => return None,
                }
            }
        }
    }
    let mut cur = Cursor {
        parts: &parts,
        part_idx: 0,
        byte_idx: 0,
    };
    let root = cur.parse_object(0)?;
    cur.skip_ws();
    (cur.part_idx == parts.len()).then_some(root)
}

fn lookup_json_template<'a, 'b>(
    mut node: &'b JsonTemplateNode<'a>,
    path: &[&[u8]],
) -> Option<&'b JsonTemplateNode<'a>> {
    for &segment in path {
        match node {
            JsonTemplateNode::Object(entries) => {
                node = &entries.iter().find(|(k, _)| k.as_slice() == segment)?.1;
            }
            JsonTemplateNode::IntSlot { .. } => return None,
        }
    }
    Some(node)
}

fn literal_json_path(args: &[EvalExpr]) -> Option<Vec<&[u8]>> {
    args.iter()
        .map(|arg| match arg {
            EvalExpr::Literal(Value::String(s)) => Some(s.as_ref()),
            _ => None,
        })
        .collect()
}

fn eval_int_slot_to_i64(
    expr: &EvalExpr,
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let col = eval_block(expr, ty, block, ctx)?;
    if col.data_type() == &DataType::Int64 {
        return Ok(Some(col));
    }
    let n = block.rows();
    let mut out = Vec::with_capacity(n);
    if let Some((buf, sel)) = col.buffer()
        && buf.view().nulls.is_none()
    {
        macro_rules! widen {
            ($slice:expr, $conv:expr) => {
                if let Some(dense) = sel.contiguous($slice) {
                    out.extend(dense.iter().copied().map($conv));
                } else {
                    for r in 0..n {
                        out.push(($conv)($slice[sel.source_row(r)]));
                    }
                }
            };
        }
        match buf.view().values {
            ColumnView::UInt8(v) => widen!(v, i64::from),
            ColumnView::UInt16(v) => widen!(v, i64::from),
            ColumnView::UInt32(v) => widen!(v, i64::from),
            ColumnView::UInt64(v) => widen!(v, |u: u64| i64::try_from(u).unwrap_or(0)),
            ColumnView::Int8(v) => widen!(v, i64::from),
            ColumnView::Int16(v) => widen!(v, i64::from),
            ColumnView::Int32(v) => widen!(v, i64::from),
            ColumnView::Int64(v) => widen!(v, |x: i64| x),
            _ => return Ok(None),
        }
    } else {
        for r in 0..n {
            let v = match ty {
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
                    col.as_i64(r).unwrap_or(0)
                }
                _ => col
                    .as_u64(r)
                    .and_then(|u| i64::try_from(u).ok())
                    .unwrap_or(0),
            };
            out.push(v);
        }
    }
    Ok(Some(Column::new(Arc::new(ColumnBuffer::from_i64(out)))))
}

fn all_int_slots_infallible(node: &JsonTemplateNode<'_>, block: &Block) -> bool {
    match node {
        JsonTemplateNode::IntSlot { expr, .. } => is_infallible_int_expr(expr, block),
        JsonTemplateNode::Object(entries) => entries
            .iter()
            .all(|(_, child)| all_int_slots_infallible(child, block)),
    }
}

fn non_target_int_slots_infallible(
    node: &JsonTemplateNode<'_>,
    path: &[&[u8]],
    block: &Block,
) -> bool {
    match (node, path) {
        (JsonTemplateNode::IntSlot { .. }, []) => true,
        (JsonTemplateNode::IntSlot { expr, .. }, _) => is_infallible_int_expr(expr, block),
        (JsonTemplateNode::Object(entries), [head, tail @ ..]) => {
            entries.iter().all(|(k, child)| {
                if k.as_slice() == *head {
                    non_target_int_slots_infallible(child, tail, block)
                } else {
                    all_int_slots_infallible(child, block)
                }
            })
        }
        (JsonTemplateNode::Object(entries), []) => entries
            .iter()
            .all(|(_, child)| all_int_slots_infallible(child, block)),
    }
}

fn is_infallible_int_expr(expr: &EvalExpr, block: &Block) -> bool {
    match expr {
        EvalExpr::Column(reg) => block
            .column(*reg)
            .is_ok_and(|col| !col.data_type().holds_null()),
        EvalExpr::Literal(v) => !v.is_null(),
        EvalExpr::Arith {
            op,
            call,
            left,
            right,
        } => {
            if call.result_type().holds_null()
                || !matches!(
                    call.result_type(),
                    DataType::UInt8
                        | DataType::UInt16
                        | DataType::UInt32
                        | DataType::UInt64
                        | DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                )
            {
                return false;
            }
            let op_ok = match op {
                ArithmeticOp::Plus
                | ArithmeticOp::Minus
                | ArithmeticOp::Multiply
                | ArithmeticOp::BitAnd
                | ArithmeticOp::BitOr
                | ArithmeticOp::BitXor => true,
                ArithmeticOp::Modulo => {
                    matches!(right.as_ref(), EvalExpr::Literal(Value::UInt64(n)) if *n != 0)
                        || matches!(right.as_ref(), EvalExpr::Literal(Value::Int64(n)) if *n > 0)
                }
                _ => false,
            };
            op_ok && is_infallible_int_expr(left, block) && is_infallible_int_expr(right, block)
        }
        _ => false,
    }
}

fn constructed_json_extract_int(
    doc: &EvalExpr,
    path_args: &[EvalExpr],
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let Some(path) = literal_json_path(path_args) else {
        return Ok(None);
    };
    if let EvalExpr::Case {
        operand: None,
        whens,
        else_expr: Some(otherwise),
        ..
    } = doc
        && let [arm] = whens.as_slice()
        && arm.cmp.is_none()
        && let Some(then_tpl) = parse_json_int_template(&arm.then)
        && let Some(else_tpl) = parse_json_int_template(otherwise)
        && non_target_int_slots_infallible(&then_tpl, &path, block)
        && non_target_int_slots_infallible(&else_tpl, &path, block)
    {
        let n = block.rows();
        let then_slot = match lookup_json_template(&then_tpl, &path) {
            Some(JsonTemplateNode::IntSlot { expr, ty }) => Some((*expr, ty)),
            _ => None,
        };
        let else_slot = match lookup_json_template(&else_tpl, &path) {
            Some(JsonTemplateNode::IntSlot { expr, ty }) => Some((*expr, ty)),
            _ => None,
        };
        let cond_mask = eval_cond_mask_bytes(&arm.when, block, ctx)?;
        if then_slot.is_none() && else_slot.is_none() {
            return Ok(Some(Column::constant(DataType::Int64, Value::Int64(0), n)));
        }
        let mut out = vec![0i64; n];
        let eval_branch = |slot: Option<(&EvalExpr, &DataType)>,
                           want_true: bool,
                           out: &mut [i64],
                           ctx: &mut dyn EvalContext|
         -> Result<bool> {
            let Some((expr, ty)) = slot else {
                return Ok(true);
            };
            if is_infallible_int_expr(expr, block) {
                let Some(col) = eval_int_slot_to_i64(expr, ty, block, ctx)? else {
                    return Ok(false);
                };
                if let Some((buf, sel)) = col.buffer()
                    && buf.view().nulls.is_none()
                    && let ColumnView::Int64(vals) = buf.view().values
                {
                    for (r, &m) in cond_mask.iter().enumerate() {
                        if (m != 0) == want_true {
                            out[r] = vals[sel.source_row(r)];
                        }
                    }
                } else {
                    for (r, &m) in cond_mask.iter().enumerate() {
                        if (m != 0) == want_true {
                            out[r] = col.as_i64(r).unwrap_or(0);
                        }
                    }
                }
                return Ok(true);
            }
            // Evaluate potentially fallible branch expressions only on the rows that take
            // that branch so CASE short-circuiting is preserved.
            let rows: Vec<u32> = cond_mask
                .iter()
                .enumerate()
                .filter_map(|(r, &m)| ((m != 0) == want_true).then_some(r as u32))
                .collect();
            if rows.is_empty() {
                return Ok(true);
            }
            let selected = block.selected(RowSelection::indices(rows.clone()))?;
            let Some(col) = eval_int_slot_to_i64(expr, ty, &selected, ctx)? else {
                return Ok(false);
            };
            for (pos, &row) in rows.iter().enumerate() {
                out[row as usize] = col.as_i64(pos).unwrap_or(0);
            }
            Ok(true)
        };
        if !eval_branch(then_slot, true, &mut out, ctx)?
            || !eval_branch(else_slot, false, &mut out, ctx)?
        {
            return Ok(None);
        }
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_i64(out)))));
    }
    if !matches!(doc, EvalExpr::Func { .. } | EvalExpr::Concat { .. }) {
        return Ok(None);
    }
    let Some(template) = parse_json_int_template(doc) else {
        return Ok(None);
    };
    if !non_target_int_slots_infallible(&template, &path, block) {
        return Ok(None);
    }
    let Some(target) = lookup_json_template(&template, &path) else {
        return Ok(Some(Column::constant(
            DataType::Int64,
            Value::Int64(0),
            block.rows(),
        )));
    };
    let JsonTemplateNode::IntSlot { expr, ty } = target else {
        return Ok(Some(Column::constant(
            DataType::Int64,
            Value::Int64(0),
            block.rows(),
        )));
    };
    eval_int_slot_to_i64(expr, ty, block, ctx)
}

struct PaddedUintSpec<'a> {
    prefix: Vec<u8>,
    suffix: Vec<u8>,
    expr: &'a EvalExpr,
    ty: DataType,
    width: usize,
    pad_byte: u8,
    left: bool,
}

fn match_padded_uint_call<'a>(
    name: &str,
    pad_args: &'a [EvalExpr],
) -> Option<(&'a EvalExpr, DataType, usize, u8, bool)> {
    if !matches!(name, "left_pad" | "right_pad") || !(2..=3).contains(&pad_args.len()) {
        return None;
    }
    let width = match &pad_args[1] {
        EvalExpr::Literal(Value::UInt64(w)) => usize::try_from(*w).ok()?,
        EvalExpr::Literal(Value::Int64(w)) if *w >= 0 => usize::try_from(*w).ok()?,
        _ => return None,
    };
    if width > 4096 {
        return None;
    }
    let pad_byte = match pad_args.get(2) {
        None => b' ',
        Some(EvalExpr::Literal(Value::String(p))) => match p.as_ref() {
            [] => b' ',
            [b] => *b,
            _ => return None,
        },
        _ => return None,
    };
    let EvalExpr::Func {
        kernel: ts_kernel,
        args: ts_args,
        ..
    } = &pad_args[0]
    else {
        return None;
    };
    let Some(("to_string", [arg_ty], _)) = ts_kernel.signature() else {
        return None;
    };
    if ts_args.len() != 1
        || arg_ty.holds_null()
        || !matches!(
            arg_ty,
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        )
    {
        return None;
    }
    Some((
        &ts_args[0],
        arg_ty.clone(),
        width,
        pad_byte,
        name == "left_pad",
    ))
}

fn match_padded_uint_concat<'a>(args: &'a [EvalExpr]) -> Option<PaddedUintSpec<'a>> {
    let mut prefix = Vec::new();
    let mut suffix = Vec::new();
    let mut found: Option<(&'a EvalExpr, DataType, usize, u8, bool)> = None;
    for arg in args {
        if let EvalExpr::Literal(Value::String(s)) = arg {
            if found.is_none() {
                prefix.extend_from_slice(s);
            } else {
                suffix.extend_from_slice(s);
            }
            continue;
        }
        if found.is_some() {
            return None;
        }
        let EvalExpr::Func {
            kernel,
            args: pad_args,
            ..
        } = arg
        else {
            return None;
        };
        let (name, _, _) = kernel.signature()?;
        found = Some(match_padded_uint_call(name, pad_args)?);
    }
    let (expr, ty, width, pad_byte, left) = found?;
    Some(PaddedUintSpec {
        prefix,
        suffix,
        expr,
        ty,
        width,
        pad_byte,
        left,
    })
}

/**
 * Direct BCD-to-UUID block fast path for `to_uuid(concat(prefix, left_pad(to_string(uint), W, '0')))`.
 *
 * When every value fits in `W` decimal digits (`< 10^W`) and the padded field occupies the
 * trailing hex digits of a valid 32- or 36-char UUID template, encodes each row's exact 128-bit
 * UUID directly in registers without allocating `to_string`, `left_pad`, or `concat` buffers.
 */
fn constructed_uuid_from_padded_uint(
    doc: &EvalExpr,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let EvalExpr::Func { kernel, args, .. } = doc else {
        return Ok(None);
    };
    if !kernel
        .signature()
        .is_some_and(|(name, ..)| name == "concat")
    {
        return Ok(None);
    }
    let Some(spec) = match_padded_uint_concat(args) else {
        return Ok(None);
    };
    // Require a pure, infallible source expression because the loop below may fall back to the
    // regular evaluator if any row reaches `10^width`, and must not double-evaluate side effects.
    if !matches!(spec.expr, EvalExpr::Column(_) | EvalExpr::Literal(_)) {
        return Ok(None);
    }
    if !spec.left || spec.pad_byte != b'0' || !spec.suffix.is_empty() || spec.width == 0 {
        return Ok(None);
    }
    let total_len = spec.prefix.len() + spec.width;
    let valid_tail = match total_len {
        36 => spec.width <= 12 && spec.prefix.get(8) == Some(&b'-'),
        32 => spec.width <= 16,
        _ => false,
    };
    if !valid_tail {
        return Ok(None);
    }
    let mut template = Vec::with_capacity(total_len);
    template.extend_from_slice(&spec.prefix);
    template.resize(total_len, b'0');
    let Ok(base) = coordinator_types::read_uuid(&template) else {
        return Ok(None);
    };
    let limit = 10u64.pow(spec.width as u32);
    let col = eval_block(spec.expr, &spec.ty, block, ctx)?;
    let n = block.rows();
    static BCD2: [u8; 100] = {
        let mut t = [0u8; 100];
        let mut i = 0;
        while i < 100 {
            t[i] = (((i / 10) << 4) | (i % 10)) as u8;
            i += 1;
        }
        t
    };
    #[inline]
    fn encode_bcd_u64(mut x: u64) -> u64 {
        let mut out = 0u64;
        let mut shift = 0u32;
        while x >= 100 {
            let rem = (x % 100) as usize;
            x /= 100;
            out |= u64::from(BCD2[rem]) << shift;
            shift += 8;
        }
        if x > 0 {
            out |= u64::from(BCD2[x as usize]) << shift;
        }
        out
    }
    let mut uuids = Vec::with_capacity(n);
    if let Some((buf, sel)) = col.buffer()
        && buf.view().nulls.is_none()
    {
        macro_rules! encode_slice {
            ($slice:expr) => {
                if let Some(dense) = sel.contiguous($slice) {
                    for &raw in dense {
                        let v = u64::from(raw);
                        if v >= limit {
                            return Ok(None);
                        }
                        uuids.push(base | u128::from(encode_bcd_u64(v)));
                    }
                } else {
                    for r in 0..n {
                        let v = u64::from($slice[sel.source_row(r)]);
                        if v >= limit {
                            return Ok(None);
                        }
                        uuids.push(base | u128::from(encode_bcd_u64(v)));
                    }
                }
            };
        }
        match buf.view().values {
            ColumnView::UInt8(v) => encode_slice!(v),
            ColumnView::UInt16(v) => encode_slice!(v),
            ColumnView::UInt32(v) => encode_slice!(v),
            ColumnView::UInt64(v) => encode_slice!(v),
            _ => return Ok(None),
        }
    } else {
        for r in 0..n {
            let Some(v) = col.as_u64(r) else {
                return Ok(None);
            };
            if v >= limit {
                return Ok(None);
            }
            uuids.push(base | u128::from(encode_bcd_u64(v)));
        }
    }
    Ok(Some(Column::new(Arc::new(ColumnBuffer::from_uuids(
        uuids.into_iter().map(Ok),
    )?))))
}

/**
 * Single-pass fused block builder for `concat(prefix, left_pad|right_pad(to_string(uint), W, c), suffix)`
 * and `concat(prefix, to_string(uint), suffix)`.
 *
 * Eliminates intermediate `to_string` and `left_pad` string columns while preserving exact
 * padding and truncation semantics. Small-domain plain integer concats (`0..=255`) emit a
 * compact `u8`-indexed dictionary column so downstream grouping/filtering avoids per-row hashing.
 */
fn fused_concat_padded_uint(
    args: &[EvalExpr],
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    if let Some(spec) = match_padded_uint_concat(args) {
        return Ok(Some(eval_padded_uint(&spec, block, ctx)?));
    }
    fused_concat_plain_uint(args, block, ctx)
}

#[inline]
fn fmt_u64_dec(mut v: u64, dst: &mut [u8; 20]) -> &[u8] {
    static DEC2: &[u8; 200] = b"0001020304050607080910111213141516171819\
        2021222324252627282930313233343536373839\
        4041424344454647484950515253545556575859\
        6061626364656667686970717273747576777879\
        8081828384858687888990919293949596979899";
    let mut pos = 20usize;
    while v >= 100 {
        let rem = ((v % 100) as usize) * 2;
        v /= 100;
        pos -= 2;
        dst[pos] = DEC2[rem];
        dst[pos + 1] = DEC2[rem + 1];
    }
    if v >= 10 {
        let rem = (v as usize) * 2;
        pos -= 2;
        dst[pos] = DEC2[rem];
        dst[pos + 1] = DEC2[rem + 1];
    } else {
        pos -= 1;
        dst[pos] = b'0' + v as u8;
    }
    &dst[pos..]
}

fn match_to_string_uint(expr: &EvalExpr) -> Option<(&EvalExpr, DataType)> {
    let EvalExpr::Func { kernel, args, .. } = expr else {
        return None;
    };
    let Some(("to_string", [arg_ty], _)) = kernel.signature() else {
        return None;
    };
    if args.len() != 1
        || arg_ty.holds_null()
        || !matches!(
            arg_ty,
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        )
    {
        return None;
    }
    Some((&args[0], arg_ty.clone()))
}

/**
 * When a non-null unsigned integer column (`UInt8..UInt64`) has all values in `0..=255`
 * over a block of `>= 256` rows, build a compact `u8`-indexed `DataType::String` dictionary
 * by formatting each distinct value at most once instead of once per row.
 */
fn try_build_small_uint_dict(
    col: &Column,
    n: usize,
    mut format_val: impl FnMut(u8, &mut Vec<u8>),
) -> Option<Column> {
    if n < 256 {
        return None;
    }
    let (cbuf, sel) = col.buffer()?;
    let view = cbuf.view();
    if view.nulls.is_some() {
        return None;
    }
    let mut seen = [u16::MAX; 256];
    let mut dict_vals: Vec<u8> = Vec::new();
    let mut codes: Vec<u8> = Vec::with_capacity(n);
    macro_rules! scan_small {
        ($vals:expr, $always_fits:expr) => {{
            let vals = $vals;
            if let Some(slice) = sel.contiguous(vals) {
                for &raw in slice {
                    let v = u64::from(raw);
                    if !$always_fits && v > 255 {
                        return None;
                    }
                    let idx = v as usize;
                    let slot = seen[idx];
                    if slot != u16::MAX {
                        codes.push(slot as u8);
                    } else {
                        let c = dict_vals.len() as u8;
                        seen[idx] = u16::from(c);
                        dict_vals.push(v as u8);
                        codes.push(c);
                    }
                }
            } else {
                for row in 0..n {
                    let v = u64::from(vals[sel.source_row(row)]);
                    if !$always_fits && v > 255 {
                        return None;
                    }
                    let idx = v as usize;
                    let slot = seen[idx];
                    if slot != u16::MAX {
                        codes.push(slot as u8);
                    } else {
                        let c = dict_vals.len() as u8;
                        seen[idx] = u16::from(c);
                        dict_vals.push(v as u8);
                        codes.push(c);
                    }
                }
            }
        }};
    }
    match view.values {
        ColumnView::UInt8(vals) => scan_small!(vals, true),
        ColumnView::UInt16(vals) => scan_small!(vals, false),
        ColumnView::UInt32(vals) => scan_small!(vals, false),
        ColumnView::UInt64(vals) => scan_small!(vals, false),
        _ => return None,
    }
    let keys = ColumnBuffer::from_string_rows(dict_vals.len(), |row, out| {
        format_val(dict_vals[row], out);
    });
    Some(Column::new(Arc::new(ColumnBuffer::from_string_dict_u8(
        keys, codes,
    ))))
}

fn fused_concat_plain_uint(
    args: &[EvalExpr],
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let mut prefix = Vec::new();
    let mut suffix = Vec::new();
    let mut found: Option<(&EvalExpr, DataType)> = None;
    for arg in args {
        if let EvalExpr::Literal(Value::String(s)) = arg {
            if found.is_none() {
                prefix.extend_from_slice(s);
            } else {
                suffix.extend_from_slice(s);
            }
            continue;
        }
        if found.is_some() {
            return Ok(None);
        }
        let Some(matched) = match_to_string_uint(arg) else {
            return Ok(None);
        };
        found = Some(matched);
    }
    let Some((expr, ty)) = found else {
        return Ok(None);
    };
    let col = eval_block(expr, &ty, block, ctx)?;
    let n = block.rows();
    let prefix = prefix.as_slice();
    let suffix = suffix.as_slice();
    let mut digits = [0u8; 20];
    if let Some(dict_col) = try_build_small_uint_dict(&col, n, |v, out| {
        out.extend_from_slice(prefix);
        out.extend_from_slice(fmt_u64_dec(u64::from(v), &mut digits));
        out.extend_from_slice(suffix);
    }) {
        return Ok(Some(dict_col));
    }
    let buf = if let Some((cbuf, sel)) = col.buffer()
        && cbuf.view().nulls.is_none()
        && let ColumnView::UInt64(vals) = cbuf.view().values
    {
        ColumnBuffer::from_string_rows(n, |row, out| {
            out.extend_from_slice(prefix);
            out.extend_from_slice(fmt_u64_dec(vals[sel.source_row(row)], &mut digits));
            out.extend_from_slice(suffix);
        })
    } else {
        ColumnBuffer::from_string_rows(n, |row, out| {
            out.extend_from_slice(prefix);
            let v = col.as_u64(row).expect("non-null unsigned column");
            out.extend_from_slice(fmt_u64_dec(v, &mut digits));
            out.extend_from_slice(suffix);
        })
    };
    Ok(Some(Column::new(Arc::new(buf))))
}

/**
 * Single-pass fused block builder for standalone `left_pad|right_pad(to_string(uint), W, c)`.
 *
 * Avoids materializing an intermediate `to_string` column and UTF-8 char-counting pass.
 */
fn fused_standalone_padded_uint(
    name: &str,
    args: &[EvalExpr],
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let Some((expr, ty, width, pad_byte, left)) = match_padded_uint_call(name, args) else {
        return Ok(None);
    };
    let spec = PaddedUintSpec {
        prefix: Vec::new(),
        suffix: Vec::new(),
        expr,
        ty,
        width,
        pad_byte,
        left,
    };
    Ok(Some(eval_padded_uint(&spec, block, ctx)?))
}

fn eval_padded_uint(
    spec: &PaddedUintSpec<'_>,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Column> {
    let col = eval_block(spec.expr, &spec.ty, block, ctx)?;
    let n = block.rows();
    let width = spec.width;
    let pad = spec.pad_byte;
    let left = spec.left;
    let prefix = spec.prefix.as_slice();
    let suffix = spec.suffix.as_slice();
    let mut digits = [0u8; 20];
    if let Some(dict_col) = try_build_small_uint_dict(&col, n, |v, out| {
        out.extend_from_slice(prefix);
        let text = fmt_u64_dec(u64::from(v), &mut digits);
        let used = width.min(text.len());
        let padding = width - used;
        if left {
            out.resize(out.len() + padding, pad);
        }
        out.extend_from_slice(&text[..used]);
        if !left {
            out.resize(out.len() + padding, pad);
        }
        out.extend_from_slice(suffix);
    }) {
        return Ok(dict_col);
    }
    let buf = if let Some((cbuf, sel)) = col.buffer()
        && cbuf.view().nulls.is_none()
        && let ColumnView::UInt64(vals) = cbuf.view().values
    {
        ColumnBuffer::from_string_rows(n, |row, out| {
            out.extend_from_slice(prefix);
            let text = fmt_u64_dec(vals[sel.source_row(row)], &mut digits);
            let used = width.min(text.len());
            let padding = width - used;
            if left {
                out.resize(out.len() + padding, pad);
            }
            out.extend_from_slice(&text[..used]);
            if !left {
                out.resize(out.len() + padding, pad);
            }
            out.extend_from_slice(suffix);
        })
    } else {
        ColumnBuffer::from_string_rows(n, |row, out| {
            out.extend_from_slice(prefix);
            let v = col.as_u64(row).expect("non-null unsigned column");
            let text = fmt_u64_dec(v, &mut digits);
            let used = width.min(text.len());
            let padding = width - used;
            if left {
                out.resize(out.len() + padding, pad);
            }
            out.extend_from_slice(&text[..used]);
            if !left {
                out.resize(out.len() + padding, pad);
            }
            out.extend_from_slice(suffix);
        })
    };
    Ok(Column::new(Arc::new(buf)))
}

fn static_json_has_path(expr: &EvalExpr, path: &[&[u8]], block: &Block) -> Option<bool> {
    let template = parse_json_int_template(expr)?;
    all_int_slots_infallible(&template, block)
        .then(|| lookup_json_template(&template, path).is_some())
}

fn constructed_json_has_path(
    doc: &EvalExpr,
    path_args: &[EvalExpr],
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let Some(path) = literal_json_path(path_args) else {
        return Ok(None);
    };
    if let Some(found) = static_json_has_path(doc, &path, block) {
        return Ok(Some(Column::constant(
            DataType::UInt8,
            Value::UInt64(u64::from(found)),
            block.rows(),
        )));
    }
    if let EvalExpr::Case {
        operand: None,
        whens,
        else_expr: Some(otherwise),
        ..
    } = doc
        && let [arm] = whens.as_slice()
        && arm.cmp.is_none()
        && let Some(then_has) = static_json_has_path(&arm.then, &path, block)
        && let Some(else_has) = static_json_has_path(otherwise, &path, block)
    {
        let n = block.rows();
        let cond_mask = eval_cond_mask_bytes(&arm.when, block, ctx)?;
        if then_has == else_has {
            return Ok(Some(Column::constant(
                DataType::UInt8,
                Value::UInt64(u64::from(then_has)),
                n,
            )));
        }
        let out = cond_mask
            .into_iter()
            .map(|m| u8::from(if m != 0 { then_has } else { else_has }))
            .collect();
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u8(
            &DataType::UInt8,
            out,
        )?))));
    }
    constructed_json_has_path_template(doc, path_args, block, ctx)
}

/* ============================================================================
 * Constructed JSON template truth-table evaluator (`json_length`, `json_has_path`,
 * `json_valid` over `concat(...)` with integer slots, plain-ASCII string slots,
 * and up to 3 conditional literal branches).
 * ============================================================================ */

const MAX_JSON_TEMPLATE_CONDS: usize = 3;

enum JsonTplPiece<'a> {
    Lit(&'a [u8]),
    Int {
        signed: bool,
    },
    PlainString(usize),
    Cond {
        cond_idx: usize,
        then_bytes: &'a [u8],
        else_bytes: &'a [u8],
    },
}

fn collect_json_tpl_pieces<'a>(
    expr: &'a EvalExpr,
    block: &Block,
    pieces: &mut Vec<JsonTplPiece<'a>>,
    conds: &mut Vec<&'a EvalExpr>,
) -> bool {
    match expr {
        EvalExpr::Literal(Value::String(bytes)) => {
            pieces.push(JsonTplPiece::Lit(bytes));
            true
        }
        EvalExpr::Concat { left, right } => {
            collect_json_tpl_pieces(left, block, pieces, conds)
                && collect_json_tpl_pieces(right, block, pieces, conds)
        }
        EvalExpr::Column(reg) => {
            let Ok(col) = block.column(*reg) else {
                return false;
            };
            if matches!(col.data_type(), DataType::String | DataType::FixedString(_)) {
                pieces.push(JsonTplPiece::PlainString(*reg));
                true
            } else {
                false
            }
        }
        EvalExpr::Func { kernel, args, .. } => match kernel.signature() {
            Some(("concat", _, _)) => args
                .iter()
                .all(|arg| collect_json_tpl_pieces(arg, block, pieces, conds)),
            Some(("to_string", [arg_ty], _))
                if args.len() == 1
                    && !arg_ty.holds_null()
                    && matches!(
                        arg_ty,
                        DataType::UInt8
                            | DataType::UInt16
                            | DataType::UInt32
                            | DataType::UInt64
                            | DataType::Int8
                            | DataType::Int16
                            | DataType::Int32
                            | DataType::Int64
                    )
                    && is_infallible_int_expr(&args[0], block) =>
            {
                let signed = matches!(
                    arg_ty,
                    DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
                );
                pieces.push(JsonTplPiece::Int { signed });
                true
            }
            Some(("if", _, _)) if args.len() == 3 => {
                let [
                    cond,
                    EvalExpr::Literal(Value::String(t)),
                    EvalExpr::Literal(Value::String(e)),
                ] = args.as_slice()
                else {
                    return false;
                };
                if conds.len() >= MAX_JSON_TEMPLATE_CONDS {
                    return false;
                }
                let cond_idx = conds.len();
                conds.push(cond);
                pieces.push(JsonTplPiece::Cond {
                    cond_idx,
                    then_bytes: t,
                    else_bytes: e,
                });
                true
            }
            _ => false,
        },
        EvalExpr::Case {
            operand: None,
            whens,
            else_expr: Some(otherwise),
            ..
        } => {
            let [arm] = whens.as_slice() else {
                return false;
            };
            if arm.cmp.is_some() {
                return false;
            }
            let (EvalExpr::Literal(Value::String(t)), EvalExpr::Literal(Value::String(e))) =
                (&arm.then, otherwise.as_ref())
            else {
                return false;
            };
            if conds.len() >= MAX_JSON_TEMPLATE_CONDS {
                return false;
            }
            let cond_idx = conds.len();
            conds.push(&arm.when);
            pieces.push(JsonTplPiece::Cond {
                cond_idx,
                then_bytes: t,
                else_bytes: e,
            });
            true
        }
        _ => false,
    }
}

fn plain_json_ascii(bytes: &[u8]) -> bool {
    bytes
        .iter()
        .all(|&b| (0x20..0x7f).contains(&b) && b != b'"' && b != b'\\')
}

/**
 * Verify that every `PlainString` column in `pieces` contains only plain JSON-safe ASCII bytes
 * across all rows of `block` (no quotes, backslashes, or control characters). Exact JSON value
 * position validation for both `PlainString` and `Int` slots is performed against each assembled
 * probe document by [`json_slots_are_value_invariant`].
 */
fn validate_json_string_slots(pieces: &[JsonTplPiece<'_>], block: &Block) -> Result<bool> {
    let mut checked_cols = Vec::new();
    for piece in pieces {
        let JsonTplPiece::PlainString(reg) = *piece else {
            continue;
        };
        if checked_cols.contains(&reg) {
            continue;
        }
        checked_cols.push(reg);
        let col = block.column(reg)?;
        if let Some(flags) =
            col.map_string_cycles(|_, bytes| Ok(u8::from(plain_json_ascii(bytes))))?
        {
            if flags.contains(&0) {
                return Ok(false);
            }
        } else {
            let read = col.string_reader();
            for row in 0..block.rows() {
                if !read(row).is_some_and(plain_json_ascii) {
                    return Ok(false);
                }
            }
        }
    }
    Ok(true)
}

/**
 * Verify against a valid assembled JSON probe that every dynamic slot is structurally
 * invariant to its runtime value:
 * - A `PlainString` slot must sit strictly inside a JSON string **value** (not an object key
 *   and not immediately after an unescaped backslash).
 * - An `Int` slot must either sit strictly inside a JSON string **value** or occupy an entire
 *   standalone JSON number token.
 */
fn json_slots_are_value_invariant(json: &[u8], slots: &[(usize, usize, bool)]) -> bool {
    let mut i = 0usize;
    let mut slot_idx = 0usize;
    while i < json.len() {
        let b = json[i];
        if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
            if slot_idx < slots.len() && slots[slot_idx].0 < i + 1 {
                return false;
            }
            i += 1;
            continue;
        }
        if b == b'"' {
            let str_start = i;
            i += 1;
            let mut str_end = i;
            let mut escape_hits_slot = false;
            while i < json.len() {
                if json[i] == b'\\' {
                    let esc_end = if json.get(i + 1) == Some(&b'u') {
                        (i + 6).min(json.len())
                    } else {
                        (i + 2).min(json.len())
                    };
                    if slots[slot_idx..]
                        .iter()
                        .take_while(|&&(s, _, _)| s < esc_end)
                        .any(|&(s, e, _)| s < esc_end && e > i + 1)
                    {
                        escape_hits_slot = true;
                    }
                    i = esc_end;
                    continue;
                }
                if json[i] == b'"' {
                    str_end = i;
                    i += 1;
                    break;
                }
                i += 1;
            }
            let mut j = i;
            while j < json.len() && matches!(json[j], b' ' | b'\t' | b'\r' | b'\n') {
                j += 1;
            }
            let is_key = json.get(j) == Some(&b':');
            while slot_idx < slots.len() && slots[slot_idx].0 < i {
                let (s, e, _) = slots[slot_idx];
                if is_key || escape_hits_slot || !(s > str_start && e <= str_end) {
                    return false;
                }
                slot_idx += 1;
            }
            continue;
        }
        if b == b'-' || b.is_ascii_digit() {
            let num_start = i;
            i += 1;
            while i < json.len()
                && matches!(json[i], b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E')
            {
                i += 1;
            }
            let num_end = i;
            while slot_idx < slots.len() && slots[slot_idx].0 < num_end {
                let (s, e, is_int) = slots[slot_idx];
                if !is_int || s != num_start || e != num_end {
                    return false;
                }
                slot_idx += 1;
            }
            continue;
        }
        if slot_idx < slots.len() && slots[slot_idx].0 < i + 1 {
            return false;
        }
        i += 1;
    }
    slot_idx == slots.len()
}

fn assemble_json_probe(
    pieces: &[JsonTplPiece<'_>],
    mask: usize,
    alt_probe: bool,
    out: &mut Vec<u8>,
    slots: &mut Vec<(usize, usize, bool)>,
) {
    out.clear();
    slots.clear();
    for piece in pieces {
        match *piece {
            JsonTplPiece::Lit(bytes) => out.extend_from_slice(bytes),
            JsonTplPiece::Int { signed } => {
                let start = out.len();
                if !alt_probe {
                    out.push(b'0');
                } else if signed {
                    out.extend_from_slice(b"-1");
                } else {
                    out.extend_from_slice(b"42");
                }
                slots.push((start, out.len(), true));
            }
            JsonTplPiece::PlainString(_) => {
                let start = out.len();
                if !alt_probe {
                    out.push(b'x');
                } else {
                    out.extend_from_slice(b"yz");
                }
                slots.push((start, out.len(), false));
            }
            JsonTplPiece::Cond {
                cond_idx,
                then_bytes,
                else_bytes,
            } => {
                let taken = ((mask >> cond_idx) & 1) != 0;
                out.extend_from_slice(if taken { then_bytes } else { else_bytes });
            }
        }
    }
}

fn select_json_node_path(input: &[u8], path: &[Value]) -> Option<coordinator_types::JsonNode> {
    let mut node = coordinator_types::parse_json(input).ok()?;
    for part in path {
        node = match (node, part) {
            (coordinator_types::JsonNode::Object(entries), Value::String(key)) => entries
                .into_iter()
                .find(|(candidate, _)| candidate.as_bytes() == key.as_ref())
                .map(|(_, child)| child)?,
            (coordinator_types::JsonNode::Object(entries), index) => {
                let pos = json_path_index(index, entries.len())?;
                entries.into_iter().nth(pos)?.1
            }
            (coordinator_types::JsonNode::Array(items), index) => {
                let pos = json_path_index(index, items.len())?;
                items.into_iter().nth(pos)?
            }
            _ => return None,
        };
    }
    Some(node)
}

fn json_path_index(value: &Value, len: usize) -> Option<usize> {
    let index = value.as_i256()?.to_i128()?;
    let pos = if index > 0 {
        index - 1
    } else {
        (len as i128).checked_add(index)?
    };
    (pos >= 0 && pos < len as i128).then_some(pos as usize)
}

fn eval_cond_mask_bytes(
    cond: &EvalExpr,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Vec<u8>> {
    let n = block.rows();
    let col = eval_block_auto(cond, block, ctx)?;
    if let Some((buf, sel)) = col.buffer()
        && buf.view().nulls.is_none()
        && let ColumnView::UInt8(vals) = buf.view().values
    {
        if let Some(dense) = sel.contiguous(vals) {
            return Ok(dense.iter().map(|&v| u8::from(v != 0)).collect());
        }
        return Ok((0..n)
            .map(|r| u8::from(vals[sel.source_row(r)] != 0))
            .collect());
    }
    Ok((0..n)
        .map(|r| u8::from(col.truth(r) == Some(true)))
        .collect())
}

fn eval_json_tpl_u64(
    conds: &[&EvalExpr],
    table: &[u64; 8],
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Column> {
    let n = block.rows();
    let combos = 1usize << conds.len();
    if table[..combos].iter().all(|&v| v == table[0]) {
        if n > 0 {
            for &cond in conds {
                let _ = eval_cond_mask_bytes(cond, block, ctx)?;
            }
        }
        return Ok(Column::constant(
            DataType::UInt64,
            Value::UInt64(table[0]),
            n,
        ));
    }
    let out: Vec<u64> = match conds.len() {
        1 => {
            let m0 = eval_cond_mask_bytes(conds[0], block, ctx)?;
            let (v0, v1) = (table[0], table[1]);
            m0.iter().map(|&b| if b != 0 { v1 } else { v0 }).collect()
        }
        2 => {
            let m0 = eval_cond_mask_bytes(conds[0], block, ctx)?;
            let m1 = eval_cond_mask_bytes(conds[1], block, ctx)?;
            m0.iter()
                .zip(&m1)
                .map(|(&a, &b)| table[usize::from(a) | (usize::from(b) << 1)])
                .collect()
        }
        3 => {
            let m0 = eval_cond_mask_bytes(conds[0], block, ctx)?;
            let m1 = eval_cond_mask_bytes(conds[1], block, ctx)?;
            let m2 = eval_cond_mask_bytes(conds[2], block, ctx)?;
            (0..n)
                .map(|i| {
                    table
                        [usize::from(m0[i]) | (usize::from(m1[i]) << 1) | (usize::from(m2[i]) << 2)]
                })
                .collect()
        }
        _ => unreachable!("bounded by MAX_JSON_TEMPLATE_CONDS"),
    };
    Ok(Column::new(Arc::new(ColumnBuffer::from_u64(out))))
}

fn eval_json_tpl_u8(
    conds: &[&EvalExpr],
    table: &[u8; 8],
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Column> {
    let n = block.rows();
    let combos = 1usize << conds.len();
    if table[..combos].iter().all(|&v| v == table[0]) {
        if n > 0 {
            for &cond in conds {
                let _ = eval_cond_mask_bytes(cond, block, ctx)?;
            }
        }
        return Ok(Column::constant(
            DataType::UInt8,
            Value::UInt64(u64::from(table[0])),
            n,
        ));
    }
    let out: Vec<u8> = match conds.len() {
        1 => {
            let m0 = eval_cond_mask_bytes(conds[0], block, ctx)?;
            let (v0, v1) = (table[0], table[1]);
            m0.iter().map(|&b| if b != 0 { v1 } else { v0 }).collect()
        }
        2 => {
            let m0 = eval_cond_mask_bytes(conds[0], block, ctx)?;
            let m1 = eval_cond_mask_bytes(conds[1], block, ctx)?;
            m0.iter()
                .zip(&m1)
                .map(|(&a, &b)| table[usize::from(a) | (usize::from(b) << 1)])
                .collect()
        }
        3 => {
            let m0 = eval_cond_mask_bytes(conds[0], block, ctx)?;
            let m1 = eval_cond_mask_bytes(conds[1], block, ctx)?;
            let m2 = eval_cond_mask_bytes(conds[2], block, ctx)?;
            (0..n)
                .map(|i| {
                    table
                        [usize::from(m0[i]) | (usize::from(m1[i]) << 1) | (usize::from(m2[i]) << 2)]
                })
                .collect()
        }
        _ => unreachable!("bounded by MAX_JSON_TEMPLATE_CONDS"),
    };
    Ok(Column::new(Arc::new(ColumnBuffer::from_u8(
        &DataType::UInt8,
        out,
    )?)))
}

/**
 * Evaluate `json_length(concat(...)[, path...])` directly via a pre-validated truth table
 * over conditional literal branches, avoiding string materialization and per-row JSON parsing.
 */
fn constructed_json_length(
    doc: &EvalExpr,
    path_args: &[EvalExpr],
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    if !matches!(doc, EvalExpr::Func { .. } | EvalExpr::Concat { .. }) {
        return Ok(None);
    }
    let mut path = Vec::with_capacity(path_args.len());
    for arg in path_args {
        let EvalExpr::Literal(v) = arg else {
            return Ok(None);
        };
        if v.is_null() {
            return Ok(None);
        }
        path.push(v.clone());
    }
    let mut pieces = Vec::new();
    let mut conds = Vec::new();
    if !collect_json_tpl_pieces(doc, block, &mut pieces, &mut conds) || pieces.is_empty() {
        return Ok(None);
    }
    if !validate_json_string_slots(&pieces, block)? {
        return Ok(None);
    }
    let combos = 1usize << conds.len();
    let mut table = [0u64; 8];
    let mut buf_a = Vec::with_capacity(128);
    let mut buf_b = Vec::with_capacity(128);
    let mut slots_a = Vec::new();
    let mut slots_b = Vec::new();
    for (mask, slot) in table.iter_mut().enumerate().take(combos) {
        assemble_json_probe(&pieces, mask, false, &mut buf_a, &mut slots_a);
        assemble_json_probe(&pieces, mask, true, &mut buf_b, &mut slots_b);
        if !coordinator_types::json_valid(&buf_a)
            || !coordinator_types::json_valid(&buf_b)
            || !json_slots_are_value_invariant(&buf_a, &slots_a)
            || !json_slots_are_value_invariant(&buf_b, &slots_b)
        {
            return Ok(None);
        }
        let len_a = if path.is_empty() {
            coordinator_types::json_container_length(&buf_a)
        } else {
            match select_json_node_path(&buf_a, &path) {
                Some(coordinator_types::JsonNode::Array(items)) => items.len() as u64,
                Some(coordinator_types::JsonNode::Object(entries)) => entries.len() as u64,
                _ => 0,
            }
        };
        let len_b = if path.is_empty() {
            coordinator_types::json_container_length(&buf_b)
        } else {
            match select_json_node_path(&buf_b, &path) {
                Some(coordinator_types::JsonNode::Array(items)) => items.len() as u64,
                Some(coordinator_types::JsonNode::Object(entries)) => entries.len() as u64,
                _ => 0,
            }
        };
        if len_a != len_b {
            return Ok(None);
        }
        *slot = len_a;
    }
    Ok(Some(eval_json_tpl_u64(&conds, &table, block, ctx)?))
}

fn constructed_json_has_path_template(
    doc: &EvalExpr,
    path_args: &[EvalExpr],
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    if !matches!(doc, EvalExpr::Func { .. } | EvalExpr::Concat { .. }) {
        return Ok(None);
    }
    let mut path = Vec::with_capacity(path_args.len());
    for arg in path_args {
        let EvalExpr::Literal(v) = arg else {
            return Ok(None);
        };
        if v.is_null() {
            return Ok(None);
        }
        path.push(v.clone());
    }
    let mut pieces = Vec::new();
    let mut conds = Vec::new();
    if !collect_json_tpl_pieces(doc, block, &mut pieces, &mut conds) || pieces.is_empty() {
        return Ok(None);
    }
    if !validate_json_string_slots(&pieces, block)? {
        return Ok(None);
    }
    let combos = 1usize << conds.len();
    let mut table = [0u8; 8];
    let mut buf_a = Vec::with_capacity(128);
    let mut buf_b = Vec::with_capacity(128);
    let mut slots_a = Vec::new();
    let mut slots_b = Vec::new();
    for (mask, slot) in table.iter_mut().enumerate().take(combos) {
        assemble_json_probe(&pieces, mask, false, &mut buf_a, &mut slots_a);
        assemble_json_probe(&pieces, mask, true, &mut buf_b, &mut slots_b);
        if !coordinator_types::json_valid(&buf_a)
            || !coordinator_types::json_valid(&buf_b)
            || !json_slots_are_value_invariant(&buf_a, &slots_a)
            || !json_slots_are_value_invariant(&buf_b, &slots_b)
        {
            return Ok(None);
        }
        let has_a = u8::from(select_json_node_path(&buf_a, &path).is_some());
        let has_b = u8::from(select_json_node_path(&buf_b, &path).is_some());
        if has_a != has_b {
            return Ok(None);
        }
        *slot = has_a;
    }
    Ok(Some(eval_json_tpl_u8(&conds, &table, block, ctx)?))
}

fn constructed_json_valid(
    doc: &EvalExpr,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    if !matches!(doc, EvalExpr::Func { .. } | EvalExpr::Concat { .. }) {
        return Ok(None);
    }
    let mut pieces = Vec::new();
    let mut conds = Vec::new();
    if !collect_json_tpl_pieces(doc, block, &mut pieces, &mut conds) || pieces.is_empty() {
        return Ok(None);
    }
    if !validate_json_string_slots(&pieces, block)? {
        return Ok(None);
    }
    let combos = 1usize << conds.len();
    let mut table = [0u8; 8];
    let mut buf_a = Vec::with_capacity(128);
    let mut buf_b = Vec::with_capacity(128);
    let mut slots_a = Vec::new();
    let mut slots_b = Vec::new();
    for (mask, slot) in table.iter_mut().enumerate().take(combos) {
        assemble_json_probe(&pieces, mask, false, &mut buf_a, &mut slots_a);
        assemble_json_probe(&pieces, mask, true, &mut buf_b, &mut slots_b);
        let va = u8::from(coordinator_types::json_valid(&buf_a));
        let vb = u8::from(coordinator_types::json_valid(&buf_b));
        if va != vb {
            return Ok(None);
        }
        if !slots_a.is_empty()
            && (va == 0
                || !json_slots_are_value_invariant(&buf_a, &slots_a)
                || !json_slots_are_value_invariant(&buf_b, &slots_b))
        {
            return Ok(None);
        }
        *slot = va;
    }
    Ok(Some(eval_json_tpl_u8(&conds, &table, block, ctx)?))
}

/** Evaluate arithmetic lambdas on fixed arrays of source columns. Each array position
is a column, so a reduction needs one running result per input row. */
fn fixed_array_reduction(
    expr: &EvalExpr,
    count: bool,
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let EvalExpr::HigherOrderFunc {
        kernel,
        args,
        lambdas,
        ..
    } = expr
    else {
        return Ok(None);
    };
    let [lambda] = lambdas.as_slice() else {
        return Ok(None);
    };
    let Some((name, _, _)) = kernel.signature() else {
        return Ok(None);
    };
    // A first-match search may skip later elements. Only evaluate all positions
    // together when the comparison has no conversion or execution errors.
    let first_index = count
        && name.eq_ignore_ascii_case("array_first_index")
        && matches!(&lambda.body, EvalExpr::Compare { call, .. }
            if call.arg_types().iter().all(|ty| number_kind(ty).is_some()));
    if !(first_index || name.eq_ignore_ascii_case(if count { "array_count" } else { "array_map" }))
    {
        return Ok(None);
    }
    let simple_argument =
        |expr: &EvalExpr| matches!(expr, EvalExpr::Literal(_) | EvalExpr::Column(_));
    let simple_body = match &lambda.body {
        EvalExpr::Arith {
            op: ArithmeticOp::Plus | ArithmeticOp::Minus | ArithmeticOp::Multiply,
            left,
            right,
            ..
        }
        | EvalExpr::Compare { left, right, .. } => simple_argument(left) && simple_argument(right),
        _ => false,
    };
    if !lambda.deterministic
        || !simple_body
        || (count
            && (*ty != DataType::UInt32
                || !matches!(lambda.return_type, DataType::UInt8 | DataType::Bool)))
        || (!count && (*ty != DataType::Float64 || lambda.return_type != DataType::Float64))
    {
        return Ok(None);
    }
    let Some(arrays) = args
        .iter()
        .map(|arg| match arg {
            EvalExpr::Array(items)
                if items
                    .iter()
                    .all(|v| matches!(v, EvalExpr::Column(_) | EvalExpr::Literal(_))) =>
            {
                Some(items)
            }
            _ => None,
        })
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let Some(first) = arrays.first() else {
        return Ok(None);
    };
    if arrays.len() != lambda.parameters || arrays.iter().any(|items| items.len() != first.len()) {
        return Ok(None);
    }
    let mut sums = if count {
        Vec::new()
    } else {
        vec![0.0; block.rows()]
    };
    let mut counts = if count {
        vec![0u64; block.rows()]
    } else {
        Vec::new()
    };
    for i in 0..first.len() {
        let mut body = lambda.body.clone();
        crate::replace_columns(&mut body, &mut |r| {
            r.checked_sub(lambda.parameter_base)
                .and_then(|p| arrays.get(p))
                .map(|items| items[i].clone())
        });
        let term = eval_block(&body, &lambda.return_type, block, ctx)?;
        if count {
            if let Some((values, selection)) = term.buffer()
                && let ColumnView::UInt8(mask) = values.view().values
                && let Some(mask) = match selection {
                    RowSelection::All => Some(mask),
                    RowSelection::Range { start, end } => {
                        Some(&mask[*start as usize..*end as usize])
                    }
                    _ => None,
                }
            {
                if first_index {
                    for (n, &byte) in counts.iter_mut().zip(mask) {
                        if *n == 0 && byte != 0 {
                            *n = i as u64 + 1;
                        }
                    }
                } else {
                    for (n, &byte) in counts.iter_mut().zip(mask) {
                        *n += u64::from(byte != 0);
                    }
                }
            } else {
                for (r, n) in counts.iter_mut().enumerate() {
                    if term.as_u64(r).unwrap_or(0) != 0 {
                        if !first_index {
                            *n += 1;
                        } else if *n == 0 {
                            *n = i as u64 + 1;
                        }
                    }
                }
            }
        } else if let Some(values) = dense_f64(&term) {
            for (sum, &value) in sums.iter_mut().zip(values) {
                *sum += value;
            }
        } else {
            for (r, sum) in sums.iter_mut().enumerate() {
                *sum += term.as_f64(r).expect("Float64 lambda result");
            }
        }
    }
    let output = if count {
        ColumnBuffer::from_unsigned(ty, counts)?
    } else {
        ColumnBuffer::from_f64(sums)
    };
    Ok(Some(Column::new(Arc::new(output))))
}

/** Encode only the nibbles requested by a constant byte slice of a binary hex string. */
fn hex_slice(
    slice: &dyn crate::ScalarKernel,
    args: &[EvalExpr],
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let [
        EvalExpr::Func {
            kernel,
            args: inputs,
            ..
        },
        EvalExpr::Literal(offset),
        EvalExpr::Literal(length),
    ] = args
    else {
        return Ok(None);
    };
    let Some(("hex_encode", [source_ty @ (DataType::String | DataType::FixedString(_))], _)) =
        kernel.signature()
    else {
        return Ok(None);
    };
    let [source] = inputs.as_slice() else {
        return Ok(None);
    };
    if ty != &DataType::String || slice.slice_length().is_none() {
        return Ok(None);
    }
    let position = |v: &Value| match v {
        Value::UInt64(x) if *x <= i64::MAX as u64 => usize::try_from(*x).ok(),
        Value::Int64(x) => usize::try_from(*x).ok(),
        _ => None,
    };
    let (Some(start), Some(length)) = (
        position(offset).and_then(|n| n.checked_sub(1)),
        position(length),
    ) else {
        return Ok(None);
    };
    let input = eval_block(source, source_ty, block, ctx)?;
    let read = input.string_reader();
    if start % 2 == 0 && length == 2 && block.rows() >= 1024 {
        // Every complete byte has one of 256 hex spellings. Index their shared
        // strings so grouping can evaluate each spelling once per block.
        static HEX: std::sync::OnceLock<Arc<ColumnBuffer>> = std::sync::OnceLock::new();
        let dictionary = HEX.get_or_init(|| {
            Arc::new(ColumnBuffer::from_string_rows(257, |i, out| {
                if let Ok(byte) = u8::try_from(i) {
                    out.extend_from_slice(&coordinator_types::hex_pair(byte));
                }
            }))
        });
        let offset = start / 2;
        let indices: Vec<u32> = if let Some((buffer, selection)) = input.buffer()
            && let ColumnView::Fixed { width, bytes, .. } = buffer.view().values
        {
            if offset >= width {
                return Ok(Some(Column::constant(
                    ty.clone(),
                    Value::string(b""),
                    block.rows(),
                )));
            }
            (0..block.rows())
                .map(|row| u32::from(bytes[selection.source_row(row) * width + offset]))
                .collect()
        } else {
            (0..block.rows())
                .map(|row| {
                    read(row)
                        .expect("binary hex source")
                        .get(offset)
                        .map_or(256, |&b| u32::from(b))
                })
                .collect()
        };
        return Ok(Some(
            Column::new(Arc::clone(dictionary)).selected(RowSelection::indices(indices)),
        ));
    }
    let mut output = ColumnBuffer::new(ty);
    output.reserve(block.rows());
    if start % 2 == 0 && length == 2 {
        for row in 0..block.rows() {
            let value = read(row).expect("binary hex source");
            match value.get(start / 2) {
                Some(&byte) => output.push_bytes(&coordinator_types::hex_pair(byte))?,
                None => output.push_bytes(&[])?,
            }
        }
    } else {
        let mut bytes = Vec::new();
        let stop = start.saturating_add(length).div_ceil(2);
        for row in 0..block.rows() {
            let value = read(row).expect("binary hex source");
            bytes.clear();
            for &byte in value
                .get(start / 2..stop.min(value.len()))
                .unwrap_or_default()
            {
                bytes.extend_from_slice(&coordinator_types::hex_pair(byte));
            }
            let first = (start % 2).min(bytes.len());
            output.push_bytes(&bytes[first..first + length.min(bytes.len() - first)])?;
        }
    }
    Ok(Some(Column::new(Arc::new(output))))
}

/** Gather directly from value columns when a map constructor uses constant UInt64
 * keys. Search in constructor order so the first occurrence of a duplicate key wins. */
fn constructed_map_element(
    kernel: &dyn crate::ScalarKernel,
    args: &[EvalExpr],
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let Some((name, signature, _)) = kernel.signature() else {
        return Ok(None);
    };
    let [
        DataType::Map(map),
        index_ty @ (DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64),
    ] = signature
    else {
        return Ok(None);
    };
    if !name.eq_ignore_ascii_case("array_element")
        || map.key != DataType::UInt64
        || map.value != *ty
    {
        return Ok(None);
    }
    let [
        EvalExpr::Func {
            kernel: constructor,
            args: pairs,
            ..
        },
        index,
    ] = args
    else {
        return Ok(None);
    };
    let Some((name, types, _)) = constructor.signature() else {
        return Ok(None);
    };
    if !name.eq_ignore_ascii_case("map")
        || pairs.len() != types.len()
        || !pairs.len().is_multiple_of(2)
    {
        return Ok(None);
    }
    let mut entries = Vec::with_capacity(pairs.len() / 2);
    for (pair, types) in pairs
        .as_chunks::<2>()
        .0
        .iter()
        .zip(types.as_chunks::<2>().0)
    {
        let [
            EvalExpr::Literal(Value::UInt64(key)),
            value @ (EvalExpr::Column(_) | EvalExpr::Literal(_)),
        ] = pair
        else {
            return Ok(None);
        };
        if types[0] != map.key || types[1] != map.value {
            return Ok(None);
        }
        entries.push((*key, eval_block(value, ty, block, ctx)?));
    }
    let index = eval_block(index, index_ty, block, ctx)?;
    if ty == &DataType::Float64
        && let [(a, xs), (b, ys)] = entries.as_slice()
        && let (Some(xs), Some(ys)) = (dense_f64(xs), dense_f64(ys))
        && let Some((keys, selection)) = index.buffer()
    {
        let range = match selection {
            RowSelection::All => Some(0..keys.len()),
            RowSelection::Range { start, end } => Some(*start as usize..*end as usize),
            _ => None,
        };
        if let Some(range) = range {
            macro_rules! select {
                ($keys:expr) => {
                    $keys[range]
                        .iter()
                        .zip(xs)
                        .zip(ys)
                        .map(|((&k, &x), &y)| {
                            if k as u64 == *a {
                                x
                            } else if k as u64 == *b {
                                y
                            } else {
                                0.0
                            }
                        })
                        .collect()
                };
            }
            let values = match keys.view().values {
                ColumnView::UInt8(k) => Some(select!(k)),
                ColumnView::UInt16(k) => Some(select!(k)),
                ColumnView::UInt32(k) => Some(select!(k)),
                ColumnView::UInt64(k) => Some(select!(k)),
                _ => None,
            };
            if let Some(values) = values {
                return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_f64(values)))));
            }
        }
    }
    let mut out = ColumnBuffer::new(ty);
    out.reserve(block.rows());
    for r in 0..block.rows() {
        let key = index.as_u64(r).expect("non-null UInt64 map index");
        if let Some((_, values)) = entries.iter().find(|(k, _)| *k == key) {
            out.push_column_row(values, r)?;
        } else {
            out.push_default();
        }
    }
    Ok(Some(Column::new(Arc::new(out))))
}

/** Borrow the contiguous values of a plain non-null Float64 column. */
fn dense_f64(column: &Column) -> Option<&[f64]> {
    let (buffer, selection) = column.buffer()?;
    let view = buffer.view();
    if view.nulls.is_some() {
        return None;
    }
    let ColumnView::Float64(values) = view.values else {
        return None;
    };
    match selection {
        RowSelection::All => Some(values),
        RowSelection::Range { start, end } => Some(&values[*start as usize..*end as usize]),
        _ => None,
    }
}

/** The positive, constant index of a one-byte split needs only the requested token.
Zero, negative indices, optional limits and nullable overloads use their bound kernels. */
fn split_element(
    kernel: &dyn crate::ScalarKernel,
    args: &[EvalExpr],
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let (element, args, convert) = if ty == &DataType::UInt64
        && kernel.signature().is_some_and(|(name, types, _)| {
            name.eq_ignore_ascii_case("to_uint64") && types == [DataType::String]
        })
        && let [
            EvalExpr::Func {
                kernel: inner,
                args: values,
                ..
            },
        ] = args
    {
        (inner.as_ref(), values.as_slice(), Some(kernel))
    } else if ty == &DataType::String {
        (kernel, args, None)
    } else {
        return Ok(None);
    };
    if !element
        .signature()
        .is_some_and(|(name, _, _)| name.eq_ignore_ascii_case("array_element"))
    {
        return Ok(None);
    }
    let [
        EvalExpr::Func { kernel, args, .. },
        EvalExpr::Literal(index),
    ] = args
    else {
        return Ok(None);
    };
    let Some((name, types, _)) = kernel.signature() else {
        return Ok(None);
    };
    let [EvalExpr::Literal(separator), text] = args.as_slice() else {
        return Ok(None);
    };
    if !name.eq_ignore_ascii_case("split_by_char") || types != [DataType::String, DataType::String]
    {
        return Ok(None);
    }
    let Some(&[separator]) = separator.as_bytes() else {
        return Ok(None);
    };
    let Some(index) = index
        .as_u64()
        .or_else(|| index.as_i64().and_then(|i| u64::try_from(i).ok()))
        .and_then(|i| i.checked_sub(1))
        .and_then(|i| usize::try_from(i).ok())
    else {
        return Ok(None);
    };
    if !separator.is_ascii_digit()
        && let Some(column) =
            try_eval_split_concat_uint_token(text, separator, index, convert.is_some(), block, ctx)?
    {
        return Ok(Some(column));
    }
    let text = eval_block(text, &DataType::String, block, ctx)?;
    let read = text.string_reader();
    let token = |row| {
        read(row)
            .expect("split text")
            .split(|&b| b == separator)
            .nth(index)
            .unwrap_or_default()
    };
    if let Some(convert) = convert {
        let mut numbers = Vec::with_capacity(block.rows());
        for row in 0..block.rows() {
            let bytes = token(row);
            let value = match coordinator_types::short_unsigned(bytes) {
                Some(value) => value,
                None => convert
                    .call(&[Value::string(bytes)], ctx)?
                    .as_u64()
                    .ok_or_else(|| {
                        Error::internal("unsigned conversion returned a different type")
                    })?,
            };
            numbers.push(value);
        }
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u64(numbers)))));
    }
    let mut out = ColumnBuffer::new(ty);
    out.reserve(block.rows());
    for row in 0..block.rows() {
        out.push_bytes(token(row))?;
    }
    Ok(Some(Column::new(Arc::new(out))))
}

/**
 * Algebraic extraction for `split_by_char(sep, concat(...))[k]` (and `to_uint64(...)`)
 * when a non-digit separator partitions `concat` into parts with statically known separator
 * counts and the `k`-th token falls exclusively on a `to_string(uint)` part.
 */
fn try_eval_split_concat_uint_token(
    text: &EvalExpr,
    separator: u8,
    target_token: usize,
    as_u64: bool,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let EvalExpr::Func { kernel, args, .. } = text else {
        return Ok(None);
    };
    if !kernel
        .signature()
        .is_some_and(|(name, ..)| name == "concat")
    {
        return Ok(None);
    }
    // Never skip evaluating other `concat(...)` arguments if any argument could throw or
    // have side effects (e.g. `to_string(int_div(1, 0))` or `nextval(...)`).
    let all_infallible = args.iter().all(|arg| match arg {
        EvalExpr::Literal(Value::String(_)) | EvalExpr::Column(_) => true,
        _ => match_to_string_uint(arg)
            .is_some_and(|(inner, _)| matches!(inner, EvalExpr::Column(_) | EvalExpr::Literal(_))),
    });
    if !all_infallible {
        return Ok(None);
    }
    // Track exact token index across `concat` parts. `at_boundary` is true when the immediately
    // preceding character was `separator` (or start-of-string), meaning the next part starts a
    // clean token with no preceding characters in the same token.
    let mut current_token = 0usize;
    let mut at_boundary = true;
    let mut candidate: Option<(&EvalExpr, DataType)> = None;
    for part in args {
        if let Some((inner, inner_ty)) = candidate.take() {
            // Confirm the candidate `to_string(uint)` part is terminated by `separator`!
            let EvalExpr::Literal(Value::String(s)) = part else {
                return Ok(None);
            };
            if s.first() != Some(&separator) {
                return Ok(None);
            }
            return eval_extracted_uint_token(inner, &inner_ty, as_u64, block, ctx).map(Some);
        }
        match part {
            EvalExpr::Literal(Value::String(s)) => {
                if s.is_empty() {
                    continue;
                }
                let seps = s.iter().filter(|&&b| b == separator).count();
                current_token += seps;
                at_boundary = s.last() == Some(&separator);
            }
            _ if let Some((inner, inner_ty)) = match_to_string_uint(part) => {
                if current_token == target_token && at_boundary {
                    candidate = Some((inner, inner_ty));
                }
                at_boundary = false;
            }
            EvalExpr::Column(reg) => {
                let col = block.column(*reg)?;
                if *col.data_type() != DataType::String {
                    return Ok(None);
                }
                let Some((buf, _)) = col.buffer() else {
                    return Ok(None);
                };
                let view = buf.view();
                if view.nulls.is_some() {
                    return Ok(None);
                }
                let ColumnView::Strings { ends, bytes } = view.values else {
                    return Ok(None);
                };
                let Some(cycles) = buf.string_cycles() else {
                    return Ok(None);
                };
                let mut uniform_seps: Option<usize> = None;
                let mut uniform_ends_sep: Option<bool> = None;
                for cycle in cycles {
                    for p in 0..cycle.period {
                        let row = cycle.start + p;
                        let start = if row == 0 { 0 } else { ends.end(row - 1) };
                        let s = &bytes[start..ends.end(row)];
                        if s.is_empty() {
                            return Ok(None);
                        }
                        let seps = s.iter().filter(|&&b| b == separator).count();
                        let ends_sep = s.last() == Some(&separator);
                        match uniform_seps {
                            None => uniform_seps = Some(seps),
                            Some(prev) if prev != seps => return Ok(None),
                            _ => {}
                        }
                        match uniform_ends_sep {
                            None => uniform_ends_sep = Some(ends_sep),
                            Some(prev) if prev != ends_sep => return Ok(None),
                            _ => {}
                        }
                    }
                }
                let (Some(seps), Some(ends_sep)) = (uniform_seps, uniform_ends_sep) else {
                    return Ok(None);
                };
                current_token += seps;
                at_boundary = ends_sep;
            }
            _ => return Ok(None),
        }
        if current_token > target_token && candidate.is_none() {
            return Ok(None);
        }
    }
    if let Some((inner, inner_ty)) = candidate {
        return eval_extracted_uint_token(inner, &inner_ty, as_u64, block, ctx).map(Some);
    }
    Ok(None)
}

fn eval_extracted_uint_token(
    inner: &EvalExpr,
    inner_ty: &DataType,
    as_u64: bool,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Column> {
    let col = eval_block(inner, inner_ty, block, ctx)?;
    if as_u64 {
        if *inner_ty == DataType::UInt64 {
            return Ok(col);
        }
        let n = block.rows();
        let vals: Vec<u64> = (0..n)
            .map(|r| col.as_u64(r).expect("non-null unsigned column"))
            .collect();
        return Ok(Column::new(Arc::new(ColumnBuffer::from_u64(vals))));
    }
    let n = block.rows();
    let mut digits = [0u8; 20];
    let buf = ColumnBuffer::from_string_rows(n, |row, out| {
        let v = col.as_u64(row).expect("non-null unsigned column");
        out.extend_from_slice(fmt_u64_dec(v, &mut digits));
    });
    Ok(Column::new(Arc::new(buf)))
}

/** Recognize the bytewise string overload with a non-NULL constant prefix. */
pub fn constant_string_prefix(expr: &EvalExpr) -> Option<(&EvalExpr, &[u8])> {
    match constant_string_affix(expr)? {
        (subject, StringAffix::Prefix(prefix)) => Some((subject, prefix)),
        _ => None,
    }
}

enum StringAffix<'a> {
    Prefix(&'a [u8]),
    Suffix(&'a [u8]),
}

impl StringAffix<'_> {
    fn matches(&self, value: &[u8]) -> bool {
        match self {
            Self::Prefix(bytes) => value.starts_with(bytes),
            Self::Suffix(bytes) => value.ends_with(bytes),
        }
    }
}

fn constant_string_affix(expr: &EvalExpr) -> Option<(&EvalExpr, StringAffix<'_>)> {
    let EvalExpr::Func { kernel, args, .. } = expr else {
        return None;
    };
    let (name, types, _) = kernel.signature()?;
    let [subject, EvalExpr::Literal(literal)] = args.as_slice() else {
        return None;
    };
    let affix = if name.eq_ignore_ascii_case("starts_with") {
        StringAffix::Prefix(literal.as_bytes()?)
    } else if name.eq_ignore_ascii_case("ends_with") {
        StringAffix::Suffix(literal.as_bytes()?)
    } else {
        return None;
    };
    types
        .iter()
        .all(|ty| ty.remove_nullable().is_string_or_fixed_string())
        .then_some((subject, affix))
}

/** Cast native 64-bit values directly. Exceptional inputs use the bound caster. */
fn cast_numeric(caster: &Caster, input: &Column, ty: &DataType) -> Result<Option<Column>> {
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

/**
 * Probe a constant binary tuple `IN (...)` list directly on typed column views without
 * allocating a `Value::Tuple` or cloning strings per row.
 *
 * Returns `Ok(None)` for nullable tuple elements, non-binary collations, or unsupported
 * element types so the caller falls back to the general row evaluator.
 */
fn typed_tuple_in_list(
    subjects: &[EvalExpr],
    set: &InSet,
    negated: bool,
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    if set.collation != Collation::Binary
        || !matches!(ty, DataType::Bool | DataType::UInt8)
        || subjects.is_empty()
    {
        return Ok(None);
    }
    let DataType::Tuple(tuple_ty) = &set.ty else {
        return Ok(None);
    };
    if tuple_ty.elements.len() != subjects.len()
        || tuple_ty.elements.iter().any(DataType::holds_null)
    {
        return Ok(None);
    }
    if !set.values.iter().all(|value| {
        matches!(
            value,
            Value::Tuple(elements)
                if elements.len() == subjects.len()
                    && elements.iter().all(|element| !element.is_null())
        )
    }) {
        return Ok(None);
    }
    let rows = block.rows();
    if set.values.is_empty() {
        return Ok(Some(Column::constant(
            ty.clone(),
            Value::UInt64(u64::from(negated)),
            rows,
        )));
    }
    let mut columns = Vec::with_capacity(subjects.len());
    for (subject, element_ty) in subjects.iter().zip(&tuple_ty.elements) {
        let column = eval_block(subject, element_ty, block, ctx)?;
        if column.data_type().holds_null() {
            return Ok(None);
        }
        columns.push(column);
    }
    if let [first, second] = columns.as_slice()
        && set.values.len() <= 32
    {
        let is_uint = |col: &Column| {
            matches!(
                col.data_type().remove_low_cardinality(),
                DataType::Bool
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Date
                    | DataType::DateTime(_)
            )
        };
        let is_bytes = |col: &Column| col.data_type().remove_low_cardinality() == &DataType::String;
        // Check the fixed-width unsigned integer element first so non-matching rows never
        // touch variable-length string bytes.
        let uint_and_bytes = if is_uint(first) && is_bytes(second) {
            Some((0usize, 1usize))
        } else if is_bytes(first) && is_uint(second) {
            Some((1usize, 0usize))
        } else {
            None
        };
        if let Some((uint_pos, bytes_pos)) = uint_and_bytes
            && let Some(input) = uint_input(&columns[uint_pos])
        {
            let mut pairs = Vec::with_capacity(set.values.len());
            for value in set.values.iter() {
                let Value::Tuple(elements) = value else {
                    return Ok(None);
                };
                let (Some(key), Some(bytes)) =
                    (elements[uint_pos].as_u64(), elements[bytes_pos].as_bytes())
                else {
                    return Ok(None);
                };
                pairs.push((key, bytes));
            }
            let mut mask = vec![u8::from(negated); rows];
            match_uint_bytes(&input, &pairs, &columns[bytes_pos], negated, &mut mask);
            return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u8(
                ty, mask,
            )?))));
        }
        if is_uint(first)
            && is_uint(second)
            && let (Some(left), Some(right)) = (uint_input(first), uint_input(second))
        {
            let mut pairs = Vec::with_capacity(set.values.len());
            for value in set.values.iter() {
                let Value::Tuple(elements) = value else {
                    return Ok(None);
                };
                let (Some(a), Some(b)) = (elements[0].as_u64(), elements[1].as_u64()) else {
                    return Ok(None);
                };
                pairs.push((a, b));
            }
            let mut mask = vec![u8::from(negated); rows];
            let hit = u8::from(!negated);
            for (row, slot) in mask.iter_mut().enumerate() {
                let a = uint_at(&left, row);
                if pairs.iter().any(|&(k0, _)| k0 == a) {
                    let b = uint_at(&right, row);
                    if pairs.iter().any(|&(k0, k1)| k0 == a && k1 == b) {
                        *slot = hit;
                    }
                }
            }
            return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u8(
                ty, mask,
            )?))));
        }
    }
    Ok(None)
}

fn match_uint_bytes(
    input: &UIntInput<'_>,
    pairs: &[(u64, &[u8])],
    bytes_col: &Column,
    negated: bool,
    mask: &mut [u8],
) {
    let read_bytes = bytes_col.string_reader();
    let hit = u8::from(!negated);
    match input {
        UIntInput::Buffer(values, selection) => {
            if let Some(dense) = selection.contiguous(values) {
                for (row, (&key, slot)) in dense.iter().zip(mask.iter_mut()).enumerate() {
                    if pairs.iter().any(|&(k, _)| k == key)
                        && let Some(bytes) = read_bytes(row)
                        && pairs
                            .iter()
                            .any(|&(k, expected)| k == key && expected == bytes)
                    {
                        *slot = hit;
                    }
                }
            } else {
                for (row, slot) in mask.iter_mut().enumerate() {
                    let key = values[selection.source_row(row)];
                    if pairs.iter().any(|&(k, _)| k == key)
                        && let Some(bytes) = read_bytes(row)
                        && pairs
                            .iter()
                            .any(|&(k, expected)| k == key && expected == bytes)
                    {
                        *slot = hit;
                    }
                }
            }
        }
        UIntInput::View(view, selection) => {
            for (row, slot) in mask.iter_mut().enumerate() {
                let key = view
                    .as_u64(selection.source_row(row))
                    .expect("unsigned input has an unsigned view");
                if pairs.iter().any(|&(k, _)| k == key)
                    && let Some(bytes) = read_bytes(row)
                    && pairs
                        .iter()
                        .any(|&(k, expected)| k == key && expected == bytes)
                {
                    *slot = hit;
                }
            }
        }
        UIntInput::Constant(key) => {
            if pairs.iter().any(|&(k, _)| k == *key) {
                for (row, slot) in mask.iter_mut().enumerate() {
                    if let Some(bytes) = read_bytes(row)
                        && pairs
                            .iter()
                            .any(|&(k, expected)| k == *key && expected == bytes)
                    {
                        *slot = hit;
                    }
                }
            }
        }
    }
}

/** Probe a constant binary set without constructing a Value for each input row. */
fn typed_in_list(
    column: &Column,
    set: &InSet,
    negated: bool,
    ty: &DataType,
) -> Result<Option<Column>> {
    let Column::Buffer { values, selection } = column else {
        return Ok(None);
    };
    if set.collation != Collation::Binary || values.data_type().base() != &set.ty {
        return Ok(None);
    }
    let view = values.view();
    let rows = selection.len(values.len());
    if matches!(ty, DataType::Bool | DataType::UInt8)
        && let [first, last] = set.values.as_ref()
        && let (Some(first), Some(last)) = (first.as_u64(), last.as_u64())
        && let Some(input) = uint_input(column)
    {
        let bytes = map_uint(input, rows, |value| {
            u8::from(((value == first) | (value == last)) != negated)
        });
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u8(
            ty, bytes,
        )?))));
    }
    if matches!(ty, DataType::Bool | DataType::UInt8)
        && matches!(
            set.ty,
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        )
        && (4..=rows / 4).contains(&set.values.len())
        && let (Some(low), Some(high)) = (
            set.values.first().and_then(Value::as_u64),
            set.values.last().and_then(Value::as_u64),
        )
        && high.checked_sub(low).is_some_and(|span| span < 65_536)
        && let Some(input) = uint_input(column)
    {
        // Build a bounded membership mask once per block. Wide or sparse domains
        // retain the sorted lookup, and nullable probes retain three-valued logic.
        let mut words = vec![0u64; ((high - low) as usize / 64) + 1];
        for value in set.values.iter() {
            let key = value.as_u64().expect("unsigned set key") - low;
            words[key as usize / 64] |= 1 << (key % 64);
        }
        let mask = map_uint(input, rows, |value| {
            let key = value.wrapping_sub(low);
            let found = key <= high - low && words[key as usize / 64] & (1 << (key % 64)) != 0;
            u8::from(found != negated)
        });
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u8(
            ty, mask,
        )?))));
    }
    let output = match &view.values {
        ColumnView::UInt8(_)
        | ColumnView::UInt16(_)
        | ColumnView::UInt32(_)
        | ColumnView::UInt64(_)
            if set.ty.is_unsigned_integer() =>
        {
            in_list_mask(&view, selection, rows, negated, ty, |row| {
                let value = view.as_u64(row).expect("unsigned column");
                set.values
                    .binary_search_by(|key| {
                        key.as_u64()
                            .map_or(Ordering::Greater, |key| key.cmp(&value))
                    })
                    .is_ok()
            })?
        }
        ColumnView::Int8(_)
        | ColumnView::Int16(_)
        | ColumnView::Int32(_)
        | ColumnView::Int64(_)
            if set.ty.is_integer() =>
        {
            in_list_mask(&view, selection, rows, negated, ty, |row| {
                let value = view.as_i64(row).expect("signed column");
                set.values
                    .binary_search_by(|key| {
                        key.as_i64()
                            .map_or(Ordering::Greater, |key| key.cmp(&value))
                    })
                    .is_ok()
            })?
        }
        ColumnView::Strings { .. } | ColumnView::Fixed { .. }
            if set.ty.is_string_or_fixed_string() =>
        {
            let contains = |value: &[u8]| {
                set.values
                    .binary_search_by(|key| {
                        key.as_bytes()
                            .map_or(Ordering::Greater, |key| key.cmp(value))
                    })
                    .is_ok()
            };
            if view.nulls.is_none()
                && matches!(ty, DataType::UInt8 | DataType::Bool)
                && let Some(mask) =
                    column.map_string_cycles(|_, value| Ok(u8::from(contains(value) != negated)))?
            {
                return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u8(
                    ty, mask,
                )?))));
            }
            in_list_mask(&view, selection, rows, negated, ty, |row| {
                contains(view.as_bytes(row).expect("string column"))
            })?
        }
        _ => return Ok(None),
    };
    Ok(Some(Column::new(Arc::new(output))))
}

fn in_list_mask(
    view: &ColumnViewWithNulls<'_>,
    selection: &RowSelection,
    rows: usize,
    negated: bool,
    ty: &DataType,
    contains: impl Fn(usize) -> bool,
) -> Result<ColumnBuffer> {
    if view.nulls.is_none() && *ty == DataType::UInt8 {
        let bytes = (0..rows)
            .map(|row| u8::from(contains(selection.source_row(row)) != negated))
            .collect();
        return ColumnBuffer::from_u8(ty, bytes);
    }
    let mut output = ColumnBuffer::new(ty);
    output.reserve(rows);
    for row in 0..rows {
        let source = selection.source_row(row);
        let truth = (!view.is_null(source)).then(|| contains(source) != negated);
        push_truth(&mut output, truth)?;
    }
    Ok(output)
}

/** Attach condition flags to dense primitive values without converting through scalar values. */
fn masked_numeric(
    column: &Column,
    condition: &Column,
    ty: &DataType,
    null_when_true: bool,
) -> Result<Option<Column>> {
    if !ty.is_nullable() || column.data_type() != ty.remove_nullable() {
        return Ok(None);
    }
    let Some((buffer, selection)) = column.buffer() else {
        return Ok(None);
    };
    macro_rules! gather {
        ($values:expr) => {
            match selection {
                RowSelection::All => $values.to_vec(),
                RowSelection::Range { start, end } => {
                    $values[*start as usize..*end as usize].to_vec()
                }
                RowSelection::Indices(indices) => {
                    indices.iter().map(|&r| $values[r as usize]).collect()
                }
            }
        };
    }
    let values = match (column.data_type(), buffer.view().values) {
        (ty @ (DataType::Bool | DataType::UInt8), ColumnView::UInt8(v)) => {
            ColumnBuffer::from_u8(ty, gather!(v))?
        }
        (ty @ DataType::UInt16, ColumnView::UInt16(v)) => ColumnBuffer::from_unsigned(
            ty,
            (0..column.len())
                .map(|r| u64::from(v[selection.source_row(r)]))
                .collect(),
        )?,
        (ty @ DataType::UInt32, ColumnView::UInt32(v)) => ColumnBuffer::from_unsigned(
            ty,
            (0..column.len())
                .map(|r| u64::from(v[selection.source_row(r)]))
                .collect(),
        )?,
        (DataType::UInt64, ColumnView::UInt64(v)) => ColumnBuffer::from_u64(gather!(v)),
        (DataType::Int64, ColumnView::Int64(v)) => ColumnBuffer::from_i64(gather!(v)),
        (DataType::Float64, ColumnView::Float64(v)) => ColumnBuffer::from_f64(gather!(v)),
        _ => return Ok(None),
    };
    let mut nulls = Vec::with_capacity(column.len());
    if let Some((buffer, rows)) = condition.buffer()
        && let view = buffer.view()
        && view.nulls.is_none()
        && let ColumnView::UInt8(mask) = view.values
    {
        let flag = |v: u8| u8::from((v != 0) == null_when_true);
        match rows {
            RowSelection::All => nulls.extend(mask.iter().copied().map(flag)),
            RowSelection::Range { start, end } => nulls.extend(
                mask[*start as usize..*end as usize]
                    .iter()
                    .copied()
                    .map(flag),
            ),
            RowSelection::Indices(indices) => {
                nulls.extend(indices.iter().map(|&i| flag(mask[i as usize])))
            }
        }
    } else {
        nulls.extend(
            (0..column.len())
                .map(|r| u8::from((condition.truth(r) == Some(true)) == null_when_true)),
        );
    }
    Ok(Some(Column::new(Arc::new(
        values.with_numeric_nulls(nulls)?,
    ))))
}

/** An unsigned integer survives a decimal text round trip unchanged. For a
 * conditional mixing formatted integers and text, parse only the text branch. */
fn parse_unsigned_case(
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
 * Evaluate CASE by narrowing the input to rows that have not matched an earlier arm.
 * Each branch runs only for its own rows, preserving the row evaluator's lazy errors and
 * first-match/NULL rules while keeping supported child expressions on their block paths.
 */
/**
 * Evaluate `COALESCE(e1, e2, ...)` directly into a flat numeric `ColumnBuffer` (`Float64`,
 * `UInt64`, or `Int64`) when every branch shares the target base type (or `Nullable(Nothing)`),
 * avoiding the generic `(branch, pos)` indirection table and per-row `Value` boxing.
 */
struct F64GuardArm {
    cmp_reg: usize,
    op: ComparisonOp,
    threshold: f64,
    null_when_true: bool,
    val_reg: usize,
}

#[derive(Clone, Copy)]
enum F64Fallback {
    Column(usize),
    Literal(f64),
}

fn is_null_expr(expr: &EvalExpr) -> bool {
    match expr {
        EvalExpr::Literal(Value::Null) => true,
        EvalExpr::Cast { operand, .. } => is_null_expr(operand),
        _ => false,
    }
}

fn unwrap_f64_cast(mut expr: &EvalExpr) -> &EvalExpr {
    while let EvalExpr::Cast { caster, operand } = expr {
        if *caster.result_type().remove_nullable() == DataType::Float64 {
            expr = operand.as_ref();
        } else {
            break;
        }
    }
    expr
}

fn parse_f64_guard_arm(expr: &EvalExpr) -> Option<F64GuardArm> {
    let (cond, then_e, else_e) = match expr {
        EvalExpr::Case {
            operand: None,
            whens,
            else_expr,
            ..
        } if whens.len() == 1 && whens[0].cmp.is_none() => {
            (&whens[0].when, &whens[0].then, else_expr.as_deref())
        }
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 3 && kernel.signature().is_some_and(|(name, ..)| name == "if") =>
        {
            (&args[0], &args[1], Some(&args[2]))
        }
        _ => return None,
    };
    let (null_when_true, val_expr) = if is_null_expr(then_e) {
        (true, else_e?)
    } else if else_e.is_none_or(is_null_expr) {
        (false, then_e)
    } else {
        return None;
    };
    let EvalExpr::Column(val_reg) = *unwrap_f64_cast(val_expr) else {
        return None;
    };
    let EvalExpr::Compare {
        op,
        null_safe: false,
        left,
        right,
        call,
    } = cond
    else {
        return None;
    };
    let (cmp_reg, lit, op, side) = match (left.as_ref(), right.as_ref()) {
        (EvalExpr::Column(r), EvalExpr::Literal(l)) => (*r, l, *op, 0),
        (EvalExpr::Literal(l), EvalExpr::Column(r)) => (*r, l, flip_comparison(*op), 1),
        _ => return None,
    };
    let col_ty = &call.arg_types()[side];
    let lit_ty = call.arg_types()[1 - side].remove_nullable();
    if *col_ty != DataType::Float64 || !(lit_ty.is_integer() || *lit_ty == DataType::Float64) {
        return None;
    }
    let threshold = exact_f64_literal(lit)?;
    Some(F64GuardArm {
        cmp_reg,
        op,
        threshold,
        null_when_true,
        val_reg,
    })
}

/**
 * Fused single-pass evaluator for `coalesce(CASE WHEN col op lit THEN NULL ELSE col END, ..., fallback)`
 * over non-null `Float64` columns.
 *
 * Eliminates all intermediate boolean masks, `Nullable(Float64)` buffers, and `RowSelection`
 * reallocations while preserving exact IEEE-754 / NaN semantics.
 */
fn coalesce_f64_guard_chain(items: &[EvalExpr], block: &Block) -> Result<Option<Column>> {
    if items.len() < 2 {
        return Ok(None);
    }
    let (guards, last) = items.split_at(items.len() - 1);
    let mut parsed = Vec::with_capacity(guards.len());
    for item in guards {
        let Some(arm) = parse_f64_guard_arm(item) else {
            return Ok(None);
        };
        parsed.push(arm);
    }
    let fallback = match unwrap_f64_cast(&last[0]) {
        EvalExpr::Column(reg) => F64Fallback::Column(*reg),
        EvalExpr::Literal(lit) => {
            let Some(v) = exact_f64_literal(lit) else {
                return Ok(None);
            };
            F64Fallback::Literal(v)
        }
        _ => return Ok(None),
    };
    let rows = block.rows();
    let get_f64 = |reg: usize| -> Option<(&[f64], &RowSelection)> {
        let col = block.column(reg).ok()?;
        if *col.data_type() != DataType::Float64 {
            return None;
        }
        let (buf, sel) = col.buffer()?;
        let view = buf.view();
        if view.nulls.is_some() {
            return None;
        }
        let ColumnView::Float64(vals) = view.values else {
            return None;
        };
        Some((vals, sel))
    };
    let mut arm_slices = Vec::with_capacity(parsed.len());
    for arm in &parsed {
        let Some(cmp) = get_f64(arm.cmp_reg) else {
            return Ok(None);
        };
        let Some(val) = get_f64(arm.val_reg) else {
            return Ok(None);
        };
        arm_slices.push((cmp, val));
    }
    let fb_slice = match fallback {
        F64Fallback::Column(reg) => {
            let Some(fb) = get_f64(reg) else {
                return Ok(None);
            };
            Some(fb)
        }
        F64Fallback::Literal(_) => None,
    };
    let all_contig = arm_slices
        .iter()
        .all(|((c, cs), (v, vs))| cs.contiguous(c).is_some() && vs.contiguous(v).is_some())
        && fb_slice.is_none_or(|(f, fs)| fs.contiguous(f).is_some());
    let mut out = Vec::with_capacity(rows);
    if all_contig {
        macro_rules! run_two_arm_same_op {
            ($c0:expr, $v0:expr, $t0:expr, $n0:expr, $c1:expr, $v1:expr, $t1:expr, $n1:expr, $fb:expr, $op:tt) => {{
                let c0 = $c0;
                let v0 = $v0;
                let c1 = $c1;
                let v1 = $v1;
                let fb = $fb;
                for i in 0..rows {
                    let take0 = (c0[i] $op $t0) != $n0;
                    let take1 = (c1[i] $op $t1) != $n1;
                    let second = if take1 { v1[i] } else { fb(i) };
                    out.push(if take0 { v0[i] } else { second });
                }
            }};
        }
        macro_rules! run_one_arm_op {
            ($c0:expr, $v0:expr, $t0:expr, $n0:expr, $fb:expr, $op:tt) => {{
                let c0 = $c0;
                let v0 = $v0;
                let fb = $fb;
                for i in 0..rows {
                    let take0 = (c0[i] $op $t0) != $n0;
                    out.push(if take0 { v0[i] } else { fb(i) });
                }
            }};
        }
        match (parsed.as_slice(), fallback) {
            ([a0, a1], F64Fallback::Column(_)) if a0.op == a1.op => {
                let c0 = arm_slices[0].0.1.contiguous(arm_slices[0].0.0).unwrap();
                let v0 = arm_slices[0].1.1.contiguous(arm_slices[0].1.0).unwrap();
                let c1 = arm_slices[1].0.1.contiguous(arm_slices[1].0.0).unwrap();
                let v1 = arm_slices[1].1.1.contiguous(arm_slices[1].1.0).unwrap();
                let fb = fb_slice.unwrap().1.contiguous(fb_slice.unwrap().0).unwrap();
                match a0.op {
                    ComparisonOp::Less => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |i| fb[i], <)
                    }
                    ComparisonOp::LessOrEquals => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |i| fb[i], <=)
                    }
                    ComparisonOp::Greater => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |i| fb[i], >)
                    }
                    ComparisonOp::GreaterOrEquals => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |i| fb[i], >=)
                    }
                    ComparisonOp::Equals => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |i| fb[i], ==)
                    }
                    ComparisonOp::NotEquals => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |i| fb[i], !=)
                    }
                }
            }
            ([a0, a1], F64Fallback::Literal(fb_val)) if a0.op == a1.op => {
                let c0 = arm_slices[0].0.1.contiguous(arm_slices[0].0.0).unwrap();
                let v0 = arm_slices[0].1.1.contiguous(arm_slices[0].1.0).unwrap();
                let c1 = arm_slices[1].0.1.contiguous(arm_slices[1].0.0).unwrap();
                let v1 = arm_slices[1].1.1.contiguous(arm_slices[1].1.0).unwrap();
                match a0.op {
                    ComparisonOp::Less => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |_| fb_val, <)
                    }
                    ComparisonOp::LessOrEquals => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |_| fb_val, <=)
                    }
                    ComparisonOp::Greater => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |_| fb_val, >)
                    }
                    ComparisonOp::GreaterOrEquals => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |_| fb_val, >=)
                    }
                    ComparisonOp::Equals => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |_| fb_val, ==)
                    }
                    ComparisonOp::NotEquals => {
                        run_two_arm_same_op!(c0, v0, a0.threshold, a0.null_when_true, c1, v1, a1.threshold, a1.null_when_true, |_| fb_val, !=)
                    }
                }
            }
            ([a0], F64Fallback::Column(_)) => {
                let c0 = arm_slices[0].0.1.contiguous(arm_slices[0].0.0).unwrap();
                let v0 = arm_slices[0].1.1.contiguous(arm_slices[0].1.0).unwrap();
                let fb = fb_slice.unwrap().1.contiguous(fb_slice.unwrap().0).unwrap();
                match a0.op {
                    ComparisonOp::Less => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |i| fb[i], <)
                    }
                    ComparisonOp::LessOrEquals => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |i| fb[i], <=)
                    }
                    ComparisonOp::Greater => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |i| fb[i], >)
                    }
                    ComparisonOp::GreaterOrEquals => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |i| fb[i], >=)
                    }
                    ComparisonOp::Equals => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |i| fb[i], ==)
                    }
                    ComparisonOp::NotEquals => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |i| fb[i], !=)
                    }
                }
            }
            ([a0], F64Fallback::Literal(fb_val)) => {
                let c0 = arm_slices[0].0.1.contiguous(arm_slices[0].0.0).unwrap();
                let v0 = arm_slices[0].1.1.contiguous(arm_slices[0].1.0).unwrap();
                match a0.op {
                    ComparisonOp::Less => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |_| fb_val, <)
                    }
                    ComparisonOp::LessOrEquals => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |_| fb_val, <=)
                    }
                    ComparisonOp::Greater => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |_| fb_val, >)
                    }
                    ComparisonOp::GreaterOrEquals => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |_| fb_val, >=)
                    }
                    ComparisonOp::Equals => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |_| fb_val, ==)
                    }
                    ComparisonOp::NotEquals => {
                        run_one_arm_op!(c0, v0, a0.threshold, a0.null_when_true, |_| fb_val, !=)
                    }
                }
            }
            _ => {
                let contig_arms: Vec<(&[f64], &[f64])> = arm_slices
                    .iter()
                    .map(|((c, cs), (v, vs))| {
                        (cs.contiguous(c).unwrap(), vs.contiguous(v).unwrap())
                    })
                    .collect();
                let fb_contig = fb_slice.map(|(f, fs)| fs.contiguous(f).unwrap());
                for i in 0..rows {
                    let mut picked = None;
                    for (arm, &(cs, vs)) in parsed.iter().zip(&contig_arms) {
                        if eval_f64_cmp(cs[i], arm.op, arm.threshold) != arm.null_when_true {
                            picked = Some(vs[i]);
                            break;
                        }
                    }
                    out.push(match (picked, fb_contig, fallback) {
                        (Some(v), _, _) => v,
                        (None, Some(fb), _) => fb[i],
                        (None, None, F64Fallback::Literal(v)) => v,
                        (None, None, F64Fallback::Column(_)) => unreachable!(),
                    });
                }
            }
        }
    } else {
        for i in 0..rows {
            let mut picked = None;
            for (arm, &((c, cs), (v, vs))) in parsed.iter().zip(&arm_slices) {
                let cv = c[cs.source_row(i)];
                if eval_f64_cmp(cv, arm.op, arm.threshold) != arm.null_when_true {
                    picked = Some(v[vs.source_row(i)]);
                    break;
                }
            }
            out.push(match (picked, fb_slice, fallback) {
                (Some(v), _, _) => v,
                (None, Some((f, fs)), _) => f[fs.source_row(i)],
                (None, None, F64Fallback::Literal(v)) => v,
                (None, None, F64Fallback::Column(_)) => unreachable!(),
            });
        }
    }
    Ok(Some(Column::new(Arc::new(ColumnBuffer::from_f64(out)))))
}

fn coalesce_numeric_block(
    items: &[EvalExpr],
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Option<Column>> {
    let rows = block.rows();
    if items.is_empty() {
        return Ok(None);
    }
    if *ty == DataType::Float64
        && let Some(column) = coalesce_f64_guard_chain(items, block)?
    {
        return Ok(Some(column));
    }
    let mut item_types = Vec::with_capacity(items.len());
    for item in items {
        let Ok(item_ty) = expression_type(item, block) else {
            return Ok(None);
        };
        let base = item_ty.remove_nullable();
        if base != ty && *base != DataType::Nothing {
            return Ok(None);
        }
        item_types.push(item_ty);
    }
    macro_rules! eval_typed {
        ($rust_ty:ty, $zero:expr, $view_pat:ident, $const_arm:pat => $const_val:expr, $make_buf:expr) => {{
            let mut out = vec![$zero; rows];
            let mut remaining: Option<Vec<u32>> = None;
            for (item, item_ty) in items.iter().zip(&item_types) {
                if remaining.as_ref().is_some_and(Vec::is_empty) {
                    break;
                }
                if *item_ty.remove_nullable() == DataType::Nothing {
                    continue;
                }
                let column = match &remaining {
                    None => eval_block(item, item_ty, block, ctx)?,
                    Some(rem) => {
                        let selected = block.selected(RowSelection::indices(rem.clone()))?;
                        eval_block(item, item_ty, &selected, ctx)?
                    }
                };
                if let Some(constant) = column.constant_value() {
                    if constant.is_null() {
                        continue;
                    }
                    let val: $rust_ty = match constant {
                        $const_arm => $const_val,
                        _ => return Ok(None),
                    };
                    match &remaining {
                        None => {
                            return Ok(Some(Column::constant(ty.clone(), constant.clone(), rows)));
                        }
                        Some(rem) => {
                            for &row in rem {
                                out[row as usize] = val;
                            }
                            break;
                        }
                    }
                }
                let Some((buffer, selection)) = column.buffer() else {
                    return Ok(None);
                };
                let view = buffer.view();
                let ColumnView::$view_pat(vals) = view.values else {
                    return Ok(None);
                };
                match &remaining {
                    None => {
                        if view.nulls.is_none() {
                            if column.data_type() == ty {
                                return Ok(Some(column));
                            }
                            if let Some(slice) = selection.contiguous(vals) {
                                out.copy_from_slice(slice);
                            } else {
                                for (row, slot) in out.iter_mut().enumerate() {
                                    *slot = vals[selection.source_row(row)];
                                }
                            }
                            break;
                        }
                        let nulls = view.nulls.expect("checked is_some");
                        let mut next = Vec::new();
                        if let (Some(v_slice), Some(n_slice)) =
                            (selection.contiguous(vals), selection.contiguous(nulls))
                        {
                            for (row, (&v, &n)) in v_slice.iter().zip(n_slice).enumerate() {
                                if n == 0 {
                                    out[row] = v;
                                } else {
                                    next.push(row as u32);
                                }
                            }
                        } else {
                            for row in 0..rows {
                                let src = selection.source_row(row);
                                if nulls[src] == 0 {
                                    out[row] = vals[src];
                                } else {
                                    next.push(row as u32);
                                }
                            }
                        }
                        if next.is_empty() && column.data_type() == ty {
                            return Ok(Some(column));
                        }
                        remaining = Some(next);
                    }
                    Some(rem) => {
                        if let Some(nulls) = view.nulls {
                            let mut next = Vec::new();
                            if let (Some(v_slice), Some(n_slice)) =
                                (selection.contiguous(vals), selection.contiguous(nulls))
                            {
                                for ((&row, &v), &n) in rem.iter().zip(v_slice).zip(n_slice) {
                                    if n == 0 {
                                        out[row as usize] = v;
                                    } else {
                                        next.push(row);
                                    }
                                }
                            } else {
                                for (pos, &row) in rem.iter().enumerate() {
                                    let src = selection.source_row(pos);
                                    if nulls[src] == 0 {
                                        out[row as usize] = vals[src];
                                    } else {
                                        next.push(row);
                                    }
                                }
                            }
                            remaining = Some(next);
                        } else {
                            if let Some(v_slice) = selection.contiguous(vals) {
                                for (&row, &v) in rem.iter().zip(v_slice) {
                                    out[row as usize] = v;
                                }
                            } else {
                                for (pos, &row) in rem.iter().enumerate() {
                                    out[row as usize] = vals[selection.source_row(pos)];
                                }
                            }
                            break;
                        }
                    }
                }
            }
            Ok(Some(Column::new(Arc::new($make_buf(out)))))
        }};
    }
    match ty {
        DataType::Float64 => eval_typed!(
            f64,
            0.0f64,
            Float64,
            Value::Float64(v) => *v,
            ColumnBuffer::from_f64
        ),
        DataType::UInt64 => eval_typed!(
            u64,
            0u64,
            UInt64,
            Value::UInt64(v) => *v,
            ColumnBuffer::from_u64
        ),
        DataType::Int64 => eval_typed!(
            i64,
            0i64,
            Int64,
            Value::Int64(v) => *v,
            ColumnBuffer::from_i64
        ),
        _ => Ok(None),
    }
}

fn case_block(
    operand: Option<&EvalExpr>,
    whens: &[crate::ir::CaseWhen],
    else_expr: Option<&EvalExpr>,
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Column> {
    let operand_expr = operand;
    let rows = block.rows();
    fn label_condition(expr: &EvalExpr) -> bool {
        match expr {
            EvalExpr::And(a, b) | EvalExpr::Or(a, b) => label_condition(a) && label_condition(b),
            EvalExpr::Compare {
                left,
                right,
                call,
                null_safe: false,
                ..
            } => {
                let simple = |e: &EvalExpr| matches!(e, EvalExpr::Column(_) | EvalExpr::Literal(_));
                simple(left)
                    && simple(right)
                    && call.arg_types().iter().all(|ty| ty.number_size().is_some())
            }
            _ => false,
        }
    }
    // Literal labels and numeric column comparisons cannot raise errors or observe
    // evaluation order. Assign the labels backwards so the first true arm wins.
    if operand.is_none()
        && *ty == DataType::String
        && rows >= 256
        && let Some(EvalExpr::Literal(fallback @ Value::String(_))) = else_expr
        && whens.iter().all(|arm| {
            arm.cmp.is_none()
                && matches!(arm.then, EvalExpr::Literal(Value::String(_)))
                && label_condition(&arm.when)
        })
    {
        let mut labels = ColumnBuffer::new(ty);
        labels.push(fallback.clone())?;
        let mut indices = vec![0u32; rows];
        for arm in whens.iter().rev() {
            let EvalExpr::Literal(label) = &arm.then else {
                unreachable!()
            };
            let index = labels.len() as u32;
            labels.push(label.clone())?;
            let condition = eval_block_auto(&arm.when, block, ctx)?;
            if let Some((buffer, selection)) = condition.buffer()
                && let ColumnViewWithNulls {
                    values: ColumnView::UInt8(flags),
                    nulls: None,
                } = buffer.view()
                && let Some(flags) = selection.contiguous(flags)
            {
                for (slot, &flag) in indices.iter_mut().zip(flags) {
                    if flag != 0 {
                        *slot = index;
                    }
                }
            } else {
                for (row, slot) in indices.iter_mut().enumerate() {
                    if condition.truth(row) == Some(true) {
                        *slot = index;
                    }
                }
            }
        }
        return Ok(Column::new(Arc::new(labels)).selected(RowSelection::indices(indices)));
    }
    // A searched CASE that masks one plain numeric column needs only a null map.
    // No branch expression runs on rows that the condition excludes.
    if operand.is_none()
        && ty.is_nullable()
        && let [arm] = whens
        && arm.cmp.is_none()
    {
        fn register(expr: &EvalExpr) -> Option<usize> {
            match expr {
                EvalExpr::Column(r) => Some(*r),
                EvalExpr::Cast { caster, operand } if caster.is_identity() => register(operand),
                _ => None,
            }
        }
        let source = match (&arm.then, else_expr) {
            (EvalExpr::Literal(Value::Null), Some(otherwise)) => {
                register(otherwise).map(|r| (r, true))
            }
            (then, None | Some(EvalExpr::Literal(Value::Null))) => {
                register(then).map(|r| (r, false))
            }
            _ => None,
        };
        if let Some((r, null_when_true)) = source
            && let Some(column) = block.columns().get(r).and_then(Option::as_ref)
            && column.data_type() == ty.remove_nullable()
            && matches!(
                column.data_type(),
                DataType::Float64 | DataType::UInt64 | DataType::Int64
            )
            && column.buffer().is_some_and(|(b, _)| {
                matches!(
                    b.view().values,
                    ColumnView::Float64(_) | ColumnView::UInt64(_) | ColumnView::Int64(_)
                )
            })
        {
            let condition = eval_block(&arm.when, &expression_type(&arm.when, block)?, block, ctx)?;
            if let Some(masked) = masked_numeric(column, &condition, ty, null_when_true)? {
                return Ok(masked);
            }
        }
    }
    let mut remaining = (0..rows as u32).collect::<Vec<_>>();
    let mut branch_for_row = vec![usize::MAX; rows];
    let mut position_for_row = vec![0usize; rows];
    let mut branches = Vec::new();
    let operand = operand
        .map(|operand| {
            let operand_type = match whens.first().and_then(|arm| arm.cmp.as_ref()) {
                Some(cmp) => cmp.arg_types()[0].clone(),
                None => expression_type(operand, block)?,
            };
            eval_block(operand, &operand_type, block, ctx)
        })
        .transpose()?;

    for arm in whens {
        if remaining.is_empty() {
            break;
        }
        let selected = block.selected(RowSelection::indices(remaining.clone()))?;
        let condition = if let Some(cmp) = &arm.cmp {
            let operand = operand
                .as_ref()
                .ok_or_else(|| Error::internal("simple CASE arm without a CASE operand"))?;
            let operand = operand.selected(RowSelection::indices(remaining.clone()));
            let when_type = cmp.arg_types()[1].clone();
            let when = eval_block(&arm.when, &when_type, &selected, ctx)?;
            let result_type = comparison_bool_type(cmp.result_type());
            comparison(
                ComparisonOp::Equals,
                false,
                cmp,
                &operand,
                &when,
                &result_type,
                selected.rows(),
            )?
        } else {
            let Ok(condition_type) = expression_type(&arm.when, &selected) else {
                return eval_fallback(
                    &EvalExpr::Case {
                        operand: operand_expr.cloned().map(Box::new),
                        whens: whens.to_vec(),
                        else_expr: else_expr.cloned().map(Box::new),
                        return_type: ty.clone(),
                    },
                    ty,
                    block,
                    ctx,
                );
            };
            eval_block(&arm.when, &condition_type, &selected, ctx)?
        };
        let mut matched = Vec::new();
        let mut next = Vec::with_capacity(remaining.len());
        let mut select = |row, matches| {
            if matches {
                matched.push(row);
            } else {
                next.push(row);
            }
        };
        if let Some((buffer, selection)) = condition.buffer()
            && let ColumnViewWithNulls {
                values: ColumnView::UInt8(flags),
                nulls: None,
            } = buffer.view()
            && let Some(flags) = selection.contiguous(flags)
        {
            for (&row, &flag) in remaining.iter().zip(flags) {
                select(row, flag != 0);
            }
        } else {
            for (position, &row) in remaining.iter().enumerate() {
                select(row, condition.truth(position) == Some(true));
            }
        }
        if !matched.is_empty() {
            let branch = branches.len();
            let input = block.selected(RowSelection::indices(matched.clone()))?;
            let value = eval_block(&arm.then, ty, &input, ctx)?;
            for (position, &row) in matched.iter().enumerate() {
                branch_for_row[row as usize] = branch;
                position_for_row[row as usize] = position;
            }
            branches.push(value);
        }
        remaining = next;
    }

    if !remaining.is_empty()
        && let Some(otherwise) = else_expr
    {
        let branch = branches.len();
        let input = block.selected(RowSelection::indices(remaining.clone()))?;
        let value = eval_block(otherwise, ty, &input, ctx)?;
        for (position, &row) in remaining.iter().enumerate() {
            branch_for_row[row as usize] = branch;
            position_for_row[row as usize] = position;
        }
        branches.push(value);
    }

    if matches!(ty, DataType::String | DataType::FixedString(_))
        && rows >= 4 * (branches.len() + 1)
        && branches
            .iter()
            .all(|column| column.constant_value().is_some())
    {
        // Keep one copy of each chosen label. Grouping and string operations
        // can reuse labels by index without rebuilding the same bytes per row.
        let mut labels = ColumnBuffer::new(ty);
        for branch in &branches {
            labels.push(
                branch
                    .constant_value()
                    .expect("constant CASE branch")
                    .clone(),
            )?;
        }
        labels.push_default();
        let indices: Vec<u32> = branch_for_row
            .into_iter()
            .map(|index| index.min(branches.len()) as u32)
            .collect();
        return Ok(Column::new(Arc::new(labels)).selected(RowSelection::indices(indices)));
    }
    let mut output = ColumnBuffer::new(ty);
    output.reserve(rows);
    for row in 0..rows {
        let branch = branch_for_row[row];
        if branch == usize::MAX {
            output.push_default();
        } else {
            output.push_column_row(&branches[branch], position_for_row[row])?;
        }
    }
    Ok(Column::new(Arc::new(output)))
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum NumberKind {
    Unsigned,
    Signed,
    Float,
}

fn number_kind(ty: &DataType) -> Option<NumberKind> {
    match ty {
        DataType::LowCardinality(inner) | DataType::Nullable(inner) => number_kind(inner),
        DataType::Bool
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => Some(NumberKind::Unsigned),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            Some(NumberKind::Signed)
        }
        DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
            Some(NumberKind::Float)
        }
        _ => None,
    }
}

#[derive(Clone, Copy)]
enum Number {
    Unsigned(u64),
    Signed(i64),
    Float(f64),
}

fn number(column: &Column, row: usize) -> Option<Number> {
    if column.is_null(row) {
        return None;
    }
    match number_kind(column.data_type())? {
        NumberKind::Unsigned => column.as_u64(row).map(Number::Unsigned),
        NumberKind::Signed => column.as_i64(row).map(Number::Signed),
        NumberKind::Float => column.as_f64(row).map(Number::Float),
    }
}

impl Number {
    fn float(self) -> f64 {
        match self {
            Self::Unsigned(value) => value as f64,
            Self::Signed(value) => value as f64,
            Self::Float(value) => value,
        }
    }

    fn unsigned(self) -> u64 {
        match self {
            Self::Unsigned(value) => value,
            Self::Signed(value) => value as u64,
            Self::Float(value) => value as u64,
        }
    }
}

#[derive(Clone)]
enum FloatInput<'a> {
    Buffer(&'a [f64], &'a RowSelection),
    View(ColumnView<'a>, &'a RowSelection),
    Constant(f64),
}

fn float_input(column: &Column) -> Option<FloatInput<'_>> {
    number_kind(column.data_type())?;
    match column {
        Column::Buffer { values, selection } => {
            if column.data_type().holds_null() {
                return None;
            }
            let view = values.view();
            if view.nulls.is_some() {
                return None;
            }
            match view.values {
                ColumnView::Float64(values) => Some(FloatInput::Buffer(values, selection)),
                values => Some(FloatInput::View(values, selection)),
            }
        }
        Column::Constant { value, .. } if !value.is_null() => {
            number(column, 0).map(|value| FloatInput::Constant(value.float()))
        }
        _ => None,
    }
}

fn view_float(values: &ColumnView<'_>, row: usize) -> f64 {
    match values {
        ColumnView::UInt8(values) => values[row] as f64,
        ColumnView::UInt16(values) => values[row] as f64,
        ColumnView::UInt32(values) => values[row] as f64,
        ColumnView::UInt64(values) => values[row] as f64,
        ColumnView::Int8(values) => values[row] as f64,
        ColumnView::Int16(values) => values[row] as f64,
        ColumnView::Int32(values) => values[row] as f64,
        ColumnView::Int64(values) => values[row] as f64,
        ColumnView::UInt128(values) => values[row] as f64,
        ColumnView::Int128(values) => values[row] as f64,
        ColumnView::Float32(values) => values[row] as f64,
        ColumnView::Float64(values) => values[row],
        ColumnView::Dictionary { keys, codes, .. } => view_float(keys, codes.get(row)),
        ColumnView::Fixed { .. } => values.as_f64(row).expect("numeric fixed-width input"),
        _ => unreachable!("numeric input has a numeric view"),
    }
}

fn float_at(input: &FloatInput<'_>, row: usize) -> f64 {
    match input {
        FloatInput::Buffer(values, selection) => values[selection.source_row(row)],
        FloatInput::View(values, selection) => view_float(values, selection.source_row(row)),
        FloatInput::Constant(value) => *value,
    }
}

fn map_float<T: Clone>(input: FloatInput<'_>, rows: usize, map: impl Fn(f64) -> T) -> Vec<T> {
    match input {
        FloatInput::Buffer(values, RowSelection::All) => values.iter().map(|&v| map(v)).collect(),
        FloatInput::Buffer(values, RowSelection::Range { start, end }) => values
            [*start as usize..*end as usize]
            .iter()
            .map(|&v| map(v))
            .collect(),
        FloatInput::Buffer(values, RowSelection::Indices(indices)) => indices
            .iter()
            .map(|&row| map(values[row as usize]))
            .collect(),
        FloatInput::Constant(value) => std::iter::repeat_n(map(value), rows).collect(),
        input => (0..rows).map(|row| map(float_at(&input, row))).collect(),
    }
}

fn binary_float(
    left: FloatInput<'_>,
    right: FloatInput<'_>,
    rows: usize,
    op: impl Fn(f64, f64) -> f64 + Copy,
) -> Vec<f64> {
    match (left, right) {
        (
            FloatInput::Buffer(left, RowSelection::All),
            FloatInput::Buffer(right, RowSelection::All),
        ) => left
            .iter()
            .zip(right)
            .map(|(&left, &right)| op(left, right))
            .collect(),
        (
            FloatInput::Buffer(left, RowSelection::All),
            FloatInput::View(ColumnView::UInt8(right), RowSelection::All),
        ) => left
            .iter()
            .zip(right)
            .map(|(&left, &right)| op(left, right as f64))
            .collect(),
        (
            FloatInput::Buffer(left, RowSelection::All),
            FloatInput::View(ColumnView::UInt64(right), RowSelection::All),
        ) => left
            .iter()
            .zip(right)
            .map(|(&left, &right)| op(left, right as f64))
            .collect(),
        (
            FloatInput::View(ColumnView::UInt8(left), RowSelection::All),
            FloatInput::Buffer(right, RowSelection::All),
        ) => left
            .iter()
            .zip(right)
            .map(|(&left, &right)| op(left as f64, right))
            .collect(),
        (
            FloatInput::View(ColumnView::UInt64(left), RowSelection::All),
            FloatInput::Buffer(right, RowSelection::All),
        ) => left
            .iter()
            .zip(right)
            .map(|(&left, &right)| op(left as f64, right))
            .collect(),
        (FloatInput::Buffer(left, left_selection), FloatInput::Buffer(right, right_selection)) => {
            (0..rows)
                .map(|row| {
                    op(
                        left[left_selection.source_row(row)],
                        right[right_selection.source_row(row)],
                    )
                })
                .collect()
        }
        (
            FloatInput::Buffer(left, left_selection),
            FloatInput::View(ColumnView::UInt8(right), right_selection),
        ) => (0..rows)
            .map(|row| {
                op(
                    left[left_selection.source_row(row)],
                    right[right_selection.source_row(row)] as f64,
                )
            })
            .collect(),
        (
            FloatInput::Buffer(left, left_selection),
            FloatInput::View(ColumnView::UInt64(right), right_selection),
        ) => (0..rows)
            .map(|row| {
                op(
                    left[left_selection.source_row(row)],
                    right[right_selection.source_row(row)] as f64,
                )
            })
            .collect(),
        (
            FloatInput::View(ColumnView::UInt8(left), left_selection),
            FloatInput::Buffer(right, right_selection),
        ) => (0..rows)
            .map(|row| {
                op(
                    left[left_selection.source_row(row)] as f64,
                    right[right_selection.source_row(row)],
                )
            })
            .collect(),
        (
            FloatInput::View(ColumnView::UInt64(left), left_selection),
            FloatInput::Buffer(right, right_selection),
        ) => (0..rows)
            .map(|row| {
                op(
                    left[left_selection.source_row(row)] as f64,
                    right[right_selection.source_row(row)],
                )
            })
            .collect(),
        (FloatInput::Buffer(values, selection), FloatInput::Constant(right)) => {
            map_float(FloatInput::Buffer(values, selection), rows, |left| {
                op(left, right)
            })
        }
        (FloatInput::Constant(left), FloatInput::Buffer(values, selection)) => {
            map_float(FloatInput::Buffer(values, selection), rows, |right| {
                op(left, right)
            })
        }
        (FloatInput::Constant(left), FloatInput::Constant(right)) => {
            vec![op(left, right); rows]
        }
        (left, right) => (0..rows)
            .map(|row| op(float_at(&left, row), float_at(&right, row)))
            .collect(),
    }
}

#[derive(Clone)]
enum UIntInput<'a> {
    Buffer(&'a [u64], &'a RowSelection),
    View(ColumnView<'a>, &'a RowSelection),
    Constant(u64),
}

fn uint_input(column: &Column) -> Option<UIntInput<'_>> {
    if number_kind(column.data_type()) != Some(NumberKind::Unsigned) {
        return None;
    }
    match column {
        Column::Buffer { values, selection } => {
            if column.data_type().holds_null() {
                return None;
            }
            let view = values.view();
            if view.nulls.is_some() {
                return None;
            }
            match view.values {
                ColumnView::UInt64(values) => Some(UIntInput::Buffer(values, selection)),
                values => Some(UIntInput::View(values, selection)),
            }
        }
        Column::Constant { value, .. } if !value.is_null() => {
            value.as_u64().map(UIntInput::Constant)
        }
        _ => None,
    }
}

fn uint_at(input: &UIntInput<'_>, row: usize) -> u64 {
    match input {
        UIntInput::Buffer(values, selection) => values[selection.source_row(row)],
        UIntInput::View(values, selection) => values
            .as_u64(selection.source_row(row))
            .expect("unsigned input has an unsigned view"),
        UIntInput::Constant(value) => *value,
    }
}

fn map_uint<T: Clone>(input: UIntInput<'_>, rows: usize, map: impl Fn(u64) -> T) -> Vec<T> {
    fn selected<I: Copy + Into<u64>, O>(
        values: &[I],
        selection: &RowSelection,
        map: impl Fn(u64) -> O,
    ) -> Vec<O> {
        match selection {
            RowSelection::Indices(indices) => indices
                .iter()
                .map(move |&row| map(values[row as usize].into()))
                .collect(),
            _ => selection
                .contiguous(values)
                .expect("contiguous selection")
                .iter()
                .map(move |&v| map(v.into()))
                .collect(),
        }
    }
    match input {
        UIntInput::Buffer(values, selection) => selected(values, selection, map),
        UIntInput::View(ColumnView::UInt8(values), selection) => selected(values, selection, map),
        UIntInput::View(ColumnView::UInt16(values), selection) => selected(values, selection, map),
        UIntInput::View(ColumnView::UInt32(values), selection) => selected(values, selection, map),
        UIntInput::Constant(value) => std::iter::repeat_n(map(value), rows).collect(),
        input => (0..rows).map(|row| map(uint_at(&input, row))).collect(),
    }
}

fn binary_uint(
    left: UIntInput<'_>,
    right: UIntInput<'_>,
    rows: usize,
    op: impl Fn(u64, u64) -> u64 + Copy,
) -> Vec<u64> {
    match (left, right) {
        (
            UIntInput::Buffer(left, RowSelection::All),
            UIntInput::Buffer(right, RowSelection::All),
        ) => left
            .iter()
            .zip(right)
            .map(|(&left, &right)| op(left, right))
            .collect(),
        (left, UIntInput::Constant(right)) => map_uint(left, rows, |value| op(value, right)),
        (UIntInput::Constant(left), right) => map_uint(right, rows, |value| op(left, value)),
        (left, right) => (0..rows)
            .map(|row| op(uint_at(&left, row), uint_at(&right, row)))
            .collect(),
    }
}

/** Test unsigned divisibility without constructing quotients. Multiplication by
 * the modular inverse maps odd multiples to consecutive quotients. Rotating the
 * power-of-two factor out puts any failed low bits above the largest quotient. */
fn divisible_mask(input: UIntInput<'_>, divisor: u64, rows: usize, equals: bool) -> Vec<u8> {
    if divisor.is_power_of_two() {
        return map_uint(input, rows, move |n| {
            u8::from((n & (divisor - 1) == 0) == equals)
        });
    }
    let shift = divisor.trailing_zeros();
    let odd = divisor >> shift;
    let mut inverse = 1u64;
    // The inverse is correct modulo 2 initially; each iteration doubles the bit count.
    for _ in 0..6 {
        inverse = inverse.wrapping_mul(2u64.wrapping_sub(odd.wrapping_mul(inverse)));
    }
    let maximum = u64::MAX / divisor;
    let flag = move |n: u64| {
        let quotient = n.wrapping_mul(inverse).rotate_right(shift);
        u8::from((quotient <= maximum) == equals)
    };
    if let UIntInput::Buffer(values, selection) = &input
        && let Some(values) = selection.contiguous(values)
    {
        // Independent products share the divisor parameters and write eight flags at once.
        let (chunks, tail) = values.as_chunks::<8>();
        let mut mask = Vec::with_capacity(values.len());
        for chunk in chunks {
            mask.extend_from_slice(&chunk.map(flag));
        }
        mask.extend(tail.iter().copied().map(flag));
        return mask;
    }
    map_uint(input, rows, flag)
}

/** Compare unsigned remainders with a constant bound. An ordered comparison
 * needs only the fractional part of a reciprocal product when the numerator fits. */
fn remainder_comparison(
    input: UIntInput<'_>,
    divisor: u64,
    op: ComparisonOp,
    bound: u64,
    rows: usize,
) -> Vec<u8> {
    use ComparisonOp::*;
    let (end, invert) = match op {
        Equals | NotEquals => {
            if bound == 0 {
                return divisible_mask(input, divisor, rows, op == Equals);
            }
            return map_remainders(input, divisor, rows, |r| {
                u8::from((r == bound) == (op == Equals))
            });
        }
        Less | GreaterOrEquals => (bound, op == GreaterOrEquals),
        LessOrEquals | Greater => (bound.saturating_add(1), op == Greater),
    };
    if end == 0 || end >= divisor {
        return vec![u8::from((end != 0) != invert); rows];
    }
    if divisor <= u64::from(u32::MAX) && !divisor.is_power_of_two() {
        const SCALE: u64 = 1 << 32;
        let multiplier = SCALE.div_ceil(divisor);
        let error = multiplier * divisor - SCALE;
        let limit = (SCALE - 1) / error;
        let fits = match &input {
            UIntInput::View(ColumnView::UInt8(_), _) => u64::from(u8::MAX) <= limit,
            UIntInput::View(ColumnView::UInt16(_), _) => u64::from(u16::MAX) <= limit,
            UIntInput::View(ColumnView::UInt32(v), s) => s
                .contiguous(v)
                .is_some_and(|v| u64::from(v.iter().fold(0, |bits, &n| bits | n)) <= limit),
            UIntInput::Buffer(v, s) => s
                .contiguous(v)
                .is_some_and(|v| v.iter().fold(0, |bits, &n| bits | n) <= limit),
            UIntInput::Constant(n) => *n <= limit,
            _ => false,
        };
        if fits {
            // For n * error < SCALE, floor(low32(n * multiplier) * divisor / SCALE)
            // is exactly n % divisor. Move the threshold outside the row loop.
            let threshold = (end * SCALE).div_ceil(divisor) as u32;
            return map_uint(input, rows, |n| {
                u8::from(((n as u32).wrapping_mul(multiplier as u32) < threshold) != invert)
            });
        }
    }
    map_remainders(input, divisor, rows, |r| u8::from((r < end) != invert))
}

/** Evaluate a nonzero constant remainder and consume it before writing the output. */
fn map_remainders<T: Clone>(
    input: UIntInput<'_>,
    divisor: u64,
    rows: usize,
    map: impl Fn(u64) -> T,
) -> Vec<T> {
    if divisor.is_power_of_two() {
        let mask = divisor - 1;
        return map_uint(input, rows, |value| map(value & mask));
    }
    // Products of two 32-bit words fit a native SIMD widening multiply.
    // floor(2^32 / d) underestimates the quotient by at most one for n < 2^32.
    let narrow = match &input {
        UIntInput::View(
            ColumnView::UInt8(_) | ColumnView::UInt16(_) | ColumnView::UInt32(_),
            _,
        ) => true,
        UIntInput::Buffer(values, selection) => selection
            .contiguous(values)
            .is_some_and(|slice| slice.iter().fold(0, |bits, &n| bits | n) <= u64::from(u32::MAX)),
        UIntInput::Constant(value) => *value <= u64::from(u32::MAX),
        _ => false,
    };
    if narrow {
        let Ok(d) = u32::try_from(divisor) else {
            return map_uint(input, rows, map);
        };
        let reciprocal = (1_u64 << 32) / divisor;
        return map_uint(input, rows, |value| {
            let n = value as u32;
            let q = ((u64::from(n) * reciprocal) >> 32) as u32;
            let r = n - q * d;
            map(u64::from(if r >= d { r - d } else { r }))
        });
    }
    let divider = fastdivide::DividerU64::divide_by(divisor);
    map_uint(input, rows, |value| {
        map(value - divider.divide(value) * divisor)
    })
}

/** Read consecutive Float64 values and their matching validity flags. */
fn dense_float_with_nulls(column: &Column) -> Option<(&[f64], Option<&[u8]>)> {
    let (buffer, selection) = column.buffer()?;
    let view = buffer.view();
    let ColumnView::Float64(values) = view.values else {
        return None;
    };
    let flags = match view.nulls {
        Some(flags) => Some(selection.contiguous(flags)?),
        None => None,
    };
    Some((selection.contiguous(values)?, flags))
}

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

fn float_constant(column: &Column) -> Option<f64> {
    let value = column.constant_value()?;
    match value {
        Value::Float64(v) => Some(*v),
        Value::Int64(v) => Some(*v as f64),
        Value::UInt64(v) => Some(*v as f64),
        _ => None,
    }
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

fn native_arith(op: ArithmeticOp, args: &[DataType], result: &DataType) -> bool {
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
fn eval_f64_additive_chain(expr: &EvalExpr, block: &Block) -> Result<Option<Column>> {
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

fn scaled_unsigned_float(left: &EvalExpr, right: &EvalExpr, block: &Block) -> Option<Column> {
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

/**
 * Fuse `to_ipv4`/`to_uint32`/`to_uint64` over `(optional to_uint32/to_uint64)` over
 * `base + bit_and(col, mask)` (or `base | bit_and`, `base ^ bit_and`, or bare `bit_and(col, mask)`)
 * into a single pass without intermediate 64-bit/32-bit block allocations.
 */
fn fused_masked_unsigned_cast(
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
fn fused_scaled_float_to_int(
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

fn arithmetic(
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

fn comparison(
    op: ComparisonOp,
    null_safe: bool,
    call: &Dispatch<CompareSource>,
    left: &Column,
    right: &Column,
    ty: &DataType,
    rows: usize,
) -> Result<Column> {
    let native = (number_kind(left.data_type()).is_some()
        && number_kind(right.data_type()).is_some())
        || (left
            .data_type()
            .remove_low_cardinality_recursive()
            .remove_nullable()
            == &DataType::String
            && right
                .data_type()
                .remove_low_cardinality_recursive()
                .remove_nullable()
                == &DataType::String);
    let collation = call.source().collation.whole;
    if matches!(ty, DataType::Bool | DataType::UInt8)
        && left.data_type() == right.data_type()
        && (number_kind(left.data_type()).is_some()
            || matches!(
                left.data_type(),
                DataType::Decimal {
                    precision: 10..=18,
                    ..
                }
            ))
        && let (Some((a, sa)), Some((b, sb))) = (left.buffer(), right.buffer())
    {
        let (a, b) = (a.view(), b.view());
        if a.nulls.is_none() && b.nulls.is_none() {
            macro_rules! pair_mask {
                ($a:expr, $b:expr) => {{
                    let mask = compare_numeric_columns($a, sa, $b, sb, op, rows);
                    return Ok(Column::new(Arc::new(ColumnBuffer::from_u8(ty, mask)?)));
                }};
            }
            match (a.values, b.values) {
                (ColumnView::Float64(x), ColumnView::Float64(y)) => pair_mask!(x, y),
                (ColumnView::UInt64(x), ColumnView::UInt64(y)) => pair_mask!(x, y),
                (ColumnView::Int64(x), ColumnView::Int64(y)) => pair_mask!(x, y),
                _ => {}
            }
        }
    }
    if let Some(output) = compare_dictionaries(null_safe, call, left, right, ty)? {
        return Ok(output);
    }
    if !null_safe {
        if let Some(output) = compare_dictionary_const(left, right, false, ty, call)? {
            return Ok(output);
        }
        if let Some(output) = compare_dictionary_const(right, left, true, ty, call)? {
            return Ok(output);
        }
        if let Some(output) = compare_const(left, right, false, op, collation, ty)? {
            return Ok(output);
        }
        if let Some(output) = compare_const(right, left, true, op, collation, ty)? {
            return Ok(output);
        }
    }
    let mut output = ColumnBuffer::new(ty);
    output.reserve(rows);
    for row in 0..rows {
        if left.is_null(row) || right.is_null(row) {
            if null_safe {
                let same = left.is_null(row) && right.is_null(row);
                output.push_u64(u64::from(same == (op == ComparisonOp::Equals)))?;
            } else {
                output.push_default();
            }
            continue;
        }
        let value = if native {
            let ordering = match (number(left, row), number(right, row)) {
                (Some(a), Some(b)) => compare_numeric(a, b),
                _ => Some(compare_bytes(
                    left.as_bytes(row).unwrap_or_default(),
                    right.as_bytes(row).unwrap_or_default(),
                    collation,
                )),
            };
            holds(op, ordering)
        } else {
            let values = [left.value(row)?, right.value(row)?];
            let value = call.apply(&values)?;
            if null_safe {
                value.as_u64().unwrap_or_default() != 0
            } else {
                output.push(value)?;
                continue;
            }
        };
        output.push_u64(u64::from(value))?;
    }
    Ok(Column::new(Arc::new(output)))
}

/** Dispatch once per pair of numeric columns and compare contiguous ranges in place. */
fn compare_numeric_columns<T: PartialOrd>(
    left: &[T],
    ls: &RowSelection,
    right: &[T],
    rs: &RowSelection,
    op: ComparisonOp,
    rows: usize,
) -> Vec<u8> {
    fn range(selection: &RowSelection, rows: usize) -> Option<std::ops::Range<usize>> {
        match selection {
            RowSelection::All => Some(0..rows),
            RowSelection::Range { start, end } => Some(*start as usize..*end as usize),
            RowSelection::Indices(_) => None,
        }
    }
    let contiguous = range(ls, rows).zip(range(rs, rows));
    macro_rules! compare {
        ($op:tt) => {
            if let Some((a, b)) = contiguous {
                left[a].iter().zip(&right[b]).map(|(x,y)| u8::from(x $op y)).collect()
            } else {
                (0..rows).map(|i| u8::from(left[ls.source_row(i)] $op right[rs.source_row(i)])).collect()
            }
        };
    }
    match op {
        ComparisonOp::Equals => compare!(==),
        ComparisonOp::NotEquals => compare!(!=),
        ComparisonOp::Less => compare!(<),
        ComparisonOp::Greater => compare!(>),
        ComparisonOp::LessOrEquals => compare!(<=),
        ComparisonOp::GreaterOrEquals => compare!(>=),
    }
}

fn compare_dictionaries(
    null_safe: bool,
    call: &Dispatch<CompareSource>,
    left: &Column,
    right: &Column,
    ty: &DataType,
) -> Result<Option<Column>> {
    let (Some((left_buffer, left_selection)), Some((right_buffer, right_selection))) =
        (left.buffer(), right.buffer())
    else {
        return Ok(None);
    };
    let (
        ColumnView::Dictionary {
            codes: left_codes, ..
        },
        ColumnView::Dictionary {
            codes: right_codes, ..
        },
    ) = (left_buffer.view().values, right_buffer.view().values)
    else {
        return Ok(None);
    };
    let mut results = std::collections::HashMap::<(usize, usize), Value>::new();
    let mut evaluate = |left_source: usize, right_source: usize| -> Result<Value> {
        let key = (left_codes.get(left_source), right_codes.get(right_source));
        if let Some(value) = results.get(&key) {
            return Ok(value.clone());
        }
        let left = Column::new(Arc::clone(left_buffer))
            .selected(RowSelection::indices(vec![left_source as u32]));
        let right = Column::new(Arc::clone(right_buffer))
            .selected(RowSelection::indices(vec![right_source as u32]));
        let value = if left.is_null(0) || right.is_null(0) {
            if null_safe {
                let same = left.is_null(0) && right.is_null(0);
                Value::UInt64(u64::from(
                    same == (call.source().op == ComparisonOp::Equals),
                ))
            } else {
                Value::Null
            }
        } else {
            let value = call.apply(&[left.value(0)?, right.value(0)?])?;
            if null_safe {
                Value::UInt64(u64::from(value.as_u64().unwrap_or_default() != 0))
            } else {
                value
            }
        };
        results.insert(key, value.clone());
        Ok(value)
    };
    let rows = left_selection.len(codes_len(left_codes));
    let mut output = ColumnBuffer::new(ty);
    output.reserve(rows);
    for row in 0..rows {
        let left_source = left_selection.source_row(row);
        let right_source = right_selection.source_row(row);
        output.push(evaluate(left_source, right_source)?)?;
    }
    Ok(Some(Column::new(Arc::new(output))))
}

fn compare_dictionary_const(
    column: &Column,
    literal: &Column,
    reverse: bool,
    ty: &DataType,
    call: &Dispatch<CompareSource>,
) -> Result<Option<Column>> {
    let Some(literal) = literal.constant_value() else {
        return Ok(None);
    };
    let Some((buffer, selection)) = column.buffer() else {
        return Ok(None);
    };
    let view = buffer.view();
    let ColumnView::Dictionary { codes, .. } = view.values else {
        return Ok(None);
    };
    let mut first = Vec::<Option<u32>>::new();
    for source in 0..codes_len(codes) {
        let code = codes.get(source);
        if first.len() <= code {
            first.resize(code + 1, None);
        }
        first[code].get_or_insert(source as u32);
    }
    let mut results = Vec::with_capacity(first.len());
    for source in &first {
        let Some(source) = source else {
            results.push(Value::Null);
            continue;
        };
        let key = Column::new(Arc::clone(buffer))
            .selected(RowSelection::indices(vec![*source]))
            .value(0)?;
        let args = if reverse {
            [literal.clone(), key]
        } else {
            [key, literal.clone()]
        };
        results.push(call.apply(&args)?);
    }
    let mut output = ColumnBuffer::new(ty);
    output.reserve(selection.len(codes_len(codes)));
    let mut visit =
        |source: usize| -> Result<()> { output.push(results[codes.get(source)].clone()) };
    match selection {
        RowSelection::All => {
            for source in 0..codes_len(codes) {
                visit(source)?;
            }
        }
        RowSelection::Range { start, end } => {
            for source in *start..*end {
                visit(source as usize)?;
            }
        }
        RowSelection::Indices(indices) => {
            for &source in indices.iter() {
                visit(source as usize)?;
            }
        }
    }
    Ok(Some(Column::new(Arc::new(output))))
}

fn codes_len(codes: coordinator_columns::CodesView<'_>) -> usize {
    match codes {
        coordinator_columns::CodesView::U8(values) => values.len(),
        coordinator_columns::CodesView::U16(values) => values.len(),
        coordinator_columns::CodesView::U32(values) => values.len(),
        coordinator_columns::CodesView::U64(values) => values.len(),
    }
}

fn exact_f64_literal(value: &Value) -> Option<f64> {
    const EXACT: u64 = 1 << 53;
    match value {
        Value::Float64(value) => Some(*value),
        Value::UInt64(value) if *value <= EXACT => Some(*value as f64),
        Value::Int64(value) if value.unsigned_abs() <= EXACT => Some(*value as f64),
        _ => None,
    }
}

/** Compare a short list of integral literals in one pass over an unsigned column.
 * Only pure equality terms qualify, so all other OR arms keep their lazy evaluation. */
fn unsigned_or_mask(expr: &EvalExpr, block: &Block) -> Option<Vec<u8>> {
    const MAX_KEYS: usize = 8;
    fn collect(
        expr: &EvalExpr,
        keys: &mut [u64; MAX_KEYS],
        len: &mut usize,
        depth: usize,
    ) -> Option<usize> {
        if *len == MAX_KEYS || depth > MAX_KEYS {
            return None;
        }
        if let EvalExpr::Or(left, right) = expr {
            let column = collect(left, keys, len, depth + 1)?;
            return (collect(right, keys, len, depth + 1)? == column).then_some(column);
        }
        let EvalExpr::Compare {
            op: ComparisonOp::Equals,
            null_safe: false,
            left,
            right,
            call,
        } = expr
        else {
            return None;
        };
        let (column, literal, side) = match (left.as_ref(), right.as_ref()) {
            (EvalExpr::Column(column), EvalExpr::Literal(value)) => (*column, value, 0),
            (EvalExpr::Literal(value), EvalExpr::Column(column)) => (*column, value, 1),
            _ => return None,
        };
        if !matches!(
            call.arg_types()[side],
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        ) || !call.arg_types()[1 - side].is_integer()
        {
            return None;
        }
        keys[*len] = match literal {
            Value::UInt64(value) => *value,
            Value::Int64(value) => u64::try_from(*value).ok()?,
            _ => return None,
        };
        *len += 1;
        Some(column)
    }
    let mut keys = [0; MAX_KEYS];
    let mut len = 0;
    let register = collect(expr, &mut keys, &mut len, 0)?;
    let column = block.column(register).ok()?;
    let input = uint_input(column)?;
    if len <= 4 {
        // Repeating an existing key lets the dense loop compare four lanes without
        // a per-row search or a special marker that could collide with a real key.
        let first = keys[0];
        keys[len..4].fill(first);
        let [a, b, c, d, ..] = keys;
        Some(map_uint(input, column.len(), |v| {
            u8::from((v == a) | (v == b) | (v == c) | (v == d))
        }))
    } else {
        Some(map_uint(input, column.len(), |v| {
            u8::from(keys[..len].contains(&v))
        }))
    }
}

/** Exact inclusive bounds for two ordered comparisons on one non-null Float64
 * column. Advancing an open endpoint by one representable value preserves NaNs,
 * signed zeros and values immediately adjacent to the bound. */
pub fn float_range(expr: &EvalExpr) -> Option<(usize, f64, f64)> {
    let EvalExpr::And(left, right) = expr else {
        return None;
    };
    float_bounds(left, right)
}

fn float_bounds(left: &EvalExpr, right: &EvalExpr) -> Option<(usize, f64, f64)> {
    fn bound(expr: &EvalExpr) -> Option<(usize, bool, f64)> {
        use ComparisonOp::{Greater, GreaterOrEquals, Less, LessOrEquals};
        let EvalExpr::Compare {
            op,
            call,
            left,
            right,
            null_safe: false,
        } = expr
        else {
            return None;
        };
        let (register, literal, reversed) = match (left.as_ref(), right.as_ref()) {
            (EvalExpr::Column(i), EvalExpr::Literal(v))
                if call.arg_types()[0] == DataType::Float64 =>
            {
                (*i, v, false)
            }
            (EvalExpr::Literal(v), EvalExpr::Column(i))
                if call.arg_types()[1] == DataType::Float64 =>
            {
                (*i, v, true)
            }
            _ => return None,
        };
        let literal_type = call.arg_types()[usize::from(!reversed)].remove_nullable();
        if *literal_type != DataType::Float64 && !literal_type.is_integer() {
            return None;
        }
        let limit = exact_f64_literal(literal)?;
        if !limit.is_finite() || !matches!(op, Greater | GreaterOrEquals | Less | LessOrEquals) {
            return None;
        }
        let lower = matches!(op, Greater | GreaterOrEquals) != reversed;
        let inclusive = matches!(op, GreaterOrEquals | LessOrEquals);
        let endpoint = match (inclusive, lower) {
            (true, _) => limit,
            (false, true) => limit.next_up(),
            (false, false) => limit.next_down(),
        };
        Some((register, lower, endpoint))
    }
    let (a, lower, x) = bound(left)?;
    let (b, other_lower, y) = bound(right)?;
    if a != b || lower == other_lower {
        return None;
    }
    Some(if lower { (a, x, y) } else { (a, y, x) })
}

fn compare_const(
    column: &Column,
    literal: &Column,
    reverse: bool,
    op: ComparisonOp,
    collation: coordinator_types::Collation,
    ty: &DataType,
) -> Result<Option<Column>> {
    let literal_type = literal.data_type().remove_nullable();
    let Some(literal) = literal.constant_value() else {
        return Ok(None);
    };
    let Some((buffer, selection)) = column.buffer() else {
        return Ok(None);
    };
    if column.data_type() == &DataType::String
        && literal_type == &DataType::String
        && matches!(ty.remove_nullable(), DataType::Bool | DataType::UInt8)
        && let Some(literal) = literal.as_bytes()
        && let Some(mask) = column.map_string_cycles(|_, bytes| {
            let order = compare_bytes(bytes, literal, collation);
            Ok(u8::from(holds(
                op,
                Some(if reverse { order.reverse() } else { order }),
            )))
        })?
    {
        return Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u8(
            ty, mask,
        )?))));
    }
    let plain_int_literal = literal_type.is_integer() || matches!(literal_type, DataType::Bool);
    let plain_num_literal = plain_int_literal
        || matches!(
            literal_type,
            DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64
        );
    let view = buffer.view();
    let column_type = column.data_type().remove_nullable();
    let output = match (column_type, view.values) {
        // Equal decimal scales put both mantissas in the same units.
        (
            DataType::Decimal {
                precision: 10..=18,
                scale,
            },
            ColumnView::Int64(values),
        ) if matches!(literal_type, DataType::Decimal { scale: other, .. } if scale == other) => {
            literal
                .as_i64()
                .map(|v| compare_dense(values, v, selection, view.nulls, reverse, op, ty))
        }
        (DataType::UInt8, ColumnView::UInt8(values)) if plain_int_literal => literal
            .as_u64()
            .and_then(|v| u8::try_from(v).ok())
            .map(|literal| compare_dense(values, literal, selection, view.nulls, reverse, op, ty)),
        (DataType::UInt16, ColumnView::UInt16(values)) if plain_int_literal => literal
            .as_u64()
            .and_then(|v| u16::try_from(v).ok())
            .map(|literal| compare_dense(values, literal, selection, view.nulls, reverse, op, ty)),
        (DataType::Date, ColumnView::UInt16(values))
            if literal_type == &DataType::Date || plain_int_literal =>
        {
            literal
                .as_u64()
                .and_then(|v| u16::try_from(v).ok())
                .map(|literal| {
                    compare_dense(values, literal, selection, view.nulls, reverse, op, ty)
                })
        }
        (DataType::UInt32, ColumnView::UInt32(values)) if plain_int_literal => literal
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .map(|literal| compare_dense(values, literal, selection, view.nulls, reverse, op, ty)),
        (DataType::DateTime(_), ColumnView::UInt32(values))
            if matches!(literal_type, DataType::DateTime(_)) || plain_int_literal =>
        {
            literal
                .as_u64()
                .and_then(|v| u32::try_from(v).ok())
                .map(|literal| {
                    compare_dense(values, literal, selection, view.nulls, reverse, op, ty)
                })
        }
        (DataType::IPv4, ColumnView::UInt32(values)) if literal_type == &DataType::IPv4 => literal
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .map(|literal| compare_dense(values, literal, selection, view.nulls, reverse, op, ty)),
        (DataType::UInt64, ColumnView::UInt64(values)) if plain_int_literal => literal
            .as_u64()
            .map(|literal| compare_dense(values, literal, selection, view.nulls, reverse, op, ty)),
        (DataType::Int8, ColumnView::Int8(values)) if plain_int_literal => literal
            .as_i64()
            .and_then(|v| i8::try_from(v).ok())
            .map(|literal| compare_dense(values, literal, selection, view.nulls, reverse, op, ty)),
        (DataType::Enum8(_), ColumnView::Int8(values))
            if literal_type == column_type || plain_int_literal =>
        {
            literal
                .as_i64()
                .and_then(|v| i8::try_from(v).ok())
                .map(|literal| {
                    compare_dense(values, literal, selection, view.nulls, reverse, op, ty)
                })
        }
        (DataType::Int16, ColumnView::Int16(values)) if plain_int_literal => literal
            .as_i64()
            .and_then(|v| i16::try_from(v).ok())
            .map(|literal| compare_dense(values, literal, selection, view.nulls, reverse, op, ty)),
        (DataType::Enum16(_), ColumnView::Int16(values))
            if literal_type == column_type || plain_int_literal =>
        {
            literal
                .as_i64()
                .and_then(|v| i16::try_from(v).ok())
                .map(|literal| {
                    compare_dense(values, literal, selection, view.nulls, reverse, op, ty)
                })
        }
        (DataType::Int32, ColumnView::Int32(values)) if plain_int_literal => literal
            .as_i64()
            .and_then(|v| i32::try_from(v).ok())
            .map(|literal| compare_dense(values, literal, selection, view.nulls, reverse, op, ty)),
        (DataType::Date32, ColumnView::Int32(values))
            if literal_type == &DataType::Date32 || plain_int_literal =>
        {
            literal
                .as_i64()
                .and_then(|v| i32::try_from(v).ok())
                .map(|literal| {
                    compare_dense(values, literal, selection, view.nulls, reverse, op, ty)
                })
        }
        (DataType::Time, ColumnView::Int32(values))
            if literal_type == &DataType::Time || plain_int_literal =>
        {
            literal
                .as_i64()
                .and_then(|v| i32::try_from(v).ok())
                .map(|literal| {
                    compare_dense(values, literal, selection, view.nulls, reverse, op, ty)
                })
        }
        (DataType::Int64, ColumnView::Int64(values)) if plain_int_literal => literal
            .as_i64()
            .or_else(|| literal.as_u64().and_then(|v| i64::try_from(v).ok()))
            .map(|literal| compare_dense(values, literal, selection, view.nulls, reverse, op, ty)),
        (DataType::DateTime64(scale, _), ColumnView::Int64(values)) if matches!(literal_type, DataType::DateTime64(other, _) if other == scale) => {
            literal.as_i64().map(|literal| {
                compare_dense(values, literal, selection, view.nulls, reverse, op, ty)
            })
        }
        (DataType::Time64(scale), ColumnView::Int64(values)) if matches!(literal_type, DataType::Time64(other) if other == scale) => {
            literal.as_i64().map(|literal| {
                compare_dense(values, literal, selection, view.nulls, reverse, op, ty)
            })
        }
        (DataType::Interval(kind), ColumnView::Int64(values))
            if matches!(literal_type, DataType::Interval(other) if other == kind)
                || plain_int_literal =>
        {
            literal
                .as_i64()
                .or_else(|| literal.as_u64().and_then(|v| i64::try_from(v).ok()))
                .map(|literal| {
                    compare_dense(values, literal, selection, view.nulls, reverse, op, ty)
                })
        }
        (DataType::Float32, ColumnView::Float32(values)) if plain_num_literal => {
            exact_f64_literal(literal)
                .filter(|&v| (v as f32) as f64 == v)
                .map(|literal| {
                    compare_dense(
                        values,
                        literal as f32,
                        selection,
                        view.nulls,
                        reverse,
                        op,
                        ty,
                    )
                })
        }
        (DataType::Float64, ColumnView::Float64(values)) if plain_num_literal => {
            exact_f64_literal(literal).map(|literal| {
                compare_dense(values, literal, selection, view.nulls, reverse, op, ty)
            })
        }
        (DataType::String, values @ ColumnView::Strings { .. })
            if literal_type == &DataType::String =>
        {
            literal.as_bytes().map(|literal| {
                compare_string_const(
                    values,
                    buffer.len(),
                    selection,
                    view.nulls,
                    literal,
                    collation,
                    reverse,
                    op,
                    ty,
                )
            })
        }
        _ => None,
    };
    output.transpose()
}

/** Compare a dense string column against a literal without materializing a `Value` per row. */
#[allow(clippy::too_many_arguments)]
fn compare_string_const(
    values: ColumnView<'_>,
    source_rows: usize,
    selection: &RowSelection,
    nulls: Option<&[u8]>,
    literal: &[u8],
    collation: coordinator_types::Collation,
    reverse: bool,
    op: ComparisonOp,
    ty: &DataType,
) -> Result<Column> {
    let evaluate = |source: usize| {
        let ordering = compare_bytes(
            values.as_bytes(source).unwrap_or_default(),
            literal,
            collation,
        );
        let ordering = if reverse {
            ordering.reverse()
        } else {
            ordering
        };
        holds(op, Some(ordering))
    };
    if nulls.is_none() && matches!(ty, DataType::Bool | DataType::UInt8) {
        let mut mask = Vec::with_capacity(selection.len(source_rows));
        match selection {
            RowSelection::All => {
                for source in 0..source_rows {
                    mask.push(u8::from(evaluate(source)));
                }
            }
            RowSelection::Range { start, end } => {
                for source in *start..*end {
                    mask.push(u8::from(evaluate(source as usize)));
                }
            }
            RowSelection::Indices(indices) => {
                for &source in indices.iter() {
                    mask.push(u8::from(evaluate(source as usize)));
                }
            }
        }
        return Ok(Column::new(Arc::new(ColumnBuffer::from_u8(ty, mask)?)));
    }
    let mut output = ColumnBuffer::new(ty);
    output.reserve(selection.len(source_rows));
    let mut visit = |source: usize| -> Result<()> {
        if nulls.is_some_and(|nulls| nulls[source] != 0) {
            output.push_default();
            return Ok(());
        }
        output.push_u64(u64::from(evaluate(source)))?;
        Ok(())
    };
    match selection {
        RowSelection::All => {
            for source in 0..source_rows {
                visit(source)?;
            }
        }
        RowSelection::Range { start, end } => {
            for source in *start..*end {
                visit(source as usize)?;
            }
        }
        RowSelection::Indices(indices) => {
            for &source in indices.iter() {
                visit(source as usize)?;
            }
        }
    }
    Ok(Column::new(Arc::new(output)))
}

fn compare_dense<T: PartialOrd>(
    values: &[T],
    literal: T,
    selection: &RowSelection,
    nulls: Option<&[u8]>,
    reverse: bool,
    op: ComparisonOp,
    ty: &DataType,
) -> Result<Column> {
    if (nulls.is_none() || ty.is_nullable())
        && matches!(ty.remove_nullable(), DataType::Bool | DataType::UInt8)
    {
        let op = if reverse {
            match op {
                ComparisonOp::Less => ComparisonOp::Greater,
                ComparisonOp::Greater => ComparisonOp::Less,
                ComparisonOp::LessOrEquals => ComparisonOp::GreaterOrEquals,
                ComparisonOp::GreaterOrEquals => ComparisonOp::LessOrEquals,
                other => other,
            }
        } else {
            op
        };
        let output = match op {
            ComparisonOp::Equals => {
                dense_mask(values, &literal, selection, |left, right| left == right)
            }
            ComparisonOp::NotEquals => {
                dense_mask(values, &literal, selection, |left, right| left != right)
            }
            ComparisonOp::Less => {
                dense_mask(values, &literal, selection, |left, right| left < right)
            }
            ComparisonOp::Greater => {
                dense_mask(values, &literal, selection, |left, right| left > right)
            }
            ComparisonOp::LessOrEquals => {
                dense_mask(values, &literal, selection, |left, right| left <= right)
            }
            ComparisonOp::GreaterOrEquals => {
                dense_mask(values, &literal, selection, |left, right| left >= right)
            }
        };
        let result = if let Some(flags) = nulls {
            let selected = match selection {
                RowSelection::All => flags.to_vec(),
                RowSelection::Range { start, end } => {
                    flags[*start as usize..*end as usize].to_vec()
                }
                RowSelection::Indices(rows) => rows.iter().map(|&i| flags[i as usize]).collect(),
            };
            ColumnBuffer::from_u8(ty.remove_nullable(), output)?.with_numeric_nulls(selected)?
        } else {
            ColumnBuffer::from_u8(ty, output)?
        };
        return Ok(Column::new(Arc::new(result)));
    }
    let mut output = ColumnBuffer::new(ty);
    output.reserve(selection.len(values.len()));
    let mut visit = |source: usize| -> Result<()> {
        if nulls.is_some_and(|nulls| nulls[source] != 0) {
            output.push_default();
            return Ok(());
        }
        let ordering = values[source].partial_cmp(&literal);
        let ordering = if reverse {
            ordering.map(Ordering::reverse)
        } else {
            ordering
        };
        output.push_u64(u64::from(holds(op, ordering)))?;
        Ok(())
    };
    match selection {
        RowSelection::All => {
            for source in 0..values.len() {
                visit(source)?;
            }
        }
        RowSelection::Range { start, end } => {
            for source in *start..*end {
                visit(source as usize)?;
            }
        }
        RowSelection::Indices(indices) => {
            for &source in indices.iter() {
                visit(source as usize)?;
            }
        }
    }
    Ok(Column::new(Arc::new(output)))
}

/** Evaluate one comparison operator over a dense input without per-row Ordering. */
fn dense_mask<T: PartialOrd>(
    values: &[T],
    literal: &T,
    selection: &RowSelection,
    compare: impl Fn(&T, &T) -> bool,
) -> Vec<u8> {
    let mask = |v: &T| u8::from(compare(v, literal));
    match selection {
        RowSelection::All => values.iter().map(mask).collect(),
        RowSelection::Range { start, end } => values[*start as usize..*end as usize]
            .iter()
            .map(mask)
            .collect(),
        RowSelection::Indices(indices) => indices
            .iter()
            .map(|&row| mask(&values[row as usize]))
            .collect(),
    }
}

fn compare_numeric(a: Number, b: Number) -> Option<Ordering> {
    match (a, b) {
        (Number::Unsigned(a), Number::Unsigned(b)) => Some(a.cmp(&b)),
        (Number::Signed(a), Number::Signed(b)) => Some(a.cmp(&b)),
        (Number::Unsigned(a), Number::Signed(b)) => Some(if b < 0 {
            Ordering::Greater
        } else {
            a.cmp(&(b as u64))
        }),
        (Number::Signed(a), Number::Unsigned(b)) => Some(if a < 0 {
            Ordering::Less
        } else {
            (a as u64).cmp(&b)
        }),
        (Number::Float(a), Number::Float(b)) => a.partial_cmp(&b),
        (Number::Signed(a), Number::Float(b)) => compare_signed_float(a, b),
        (Number::Unsigned(a), Number::Float(b)) => compare_unsigned_float(a, b),
        (Number::Float(a), Number::Signed(b)) => compare_signed_float(b, a).map(Ordering::reverse),
        (Number::Float(a), Number::Unsigned(b)) => {
            compare_unsigned_float(b, a).map(Ordering::reverse)
        }
    }
}

fn compare_signed_float(value: i64, float: f64) -> Option<Ordering> {
    if float.is_nan() {
        return None;
    }
    if float >= 9_223_372_036_854_775_808.0 {
        return Some(Ordering::Less);
    }
    if float < -9_223_372_036_854_775_808.0 {
        return Some(Ordering::Greater);
    }
    let whole = float.trunc();
    Some(match value.cmp(&(whole as i64)) {
        Ordering::Equal if float > whole => Ordering::Less,
        Ordering::Equal if float < whole => Ordering::Greater,
        ordering => ordering,
    })
}

fn compare_unsigned_float(value: u64, float: f64) -> Option<Ordering> {
    if float.is_nan() {
        return None;
    }
    if float >= 18_446_744_073_709_551_616.0 {
        return Some(Ordering::Less);
    }
    if float < 0.0 {
        return Some(Ordering::Greater);
    }
    let whole = float.trunc();
    Some(match value.cmp(&(whole as u64)) {
        Ordering::Equal if float > whole => Ordering::Less,
        Ordering::Equal if float < whole => Ordering::Greater,
        ordering => ordering,
    })
}

fn holds(op: ComparisonOp, ordering: Option<Ordering>) -> bool {
    match op {
        ComparisonOp::Equals => ordering == Some(Ordering::Equal),
        ComparisonOp::NotEquals => ordering != Some(Ordering::Equal),
        ComparisonOp::Less => ordering == Some(Ordering::Less),
        ComparisonOp::Greater => ordering == Some(Ordering::Greater),
        ComparisonOp::LessOrEquals => matches!(ordering, Some(Ordering::Less | Ordering::Equal)),
        ComparisonOp::GreaterOrEquals => {
            matches!(ordering, Some(Ordering::Greater | Ordering::Equal))
        }
    }
}

fn concat(left: &Column, right: &Column, ty: &DataType, rows: usize) -> Result<Column> {
    let mut output = ColumnBuffer::new(ty);
    output.reserve(rows);
    for row in 0..rows {
        if left.is_null(row) || right.is_null(row) {
            output.push_default();
            continue;
        }
        match (left.as_bytes(row), right.as_bytes(row)) {
            (Some(a), Some(b)) => output.push_parts([a, b])?,
            _ => {
                let lv = left.value(row)?;
                let rv = right.value(row)?;
                let a = lv.as_bytes().unwrap_or_default();
                let b = rv.as_bytes().unwrap_or_default();
                output.push_parts([a, b])?;
            }
        }
    }
    Ok(Column::new(Arc::new(output)))
}

fn connective(
    or: bool,
    left: &EvalExpr,
    right: &EvalExpr,
    ty: &DataType,
    block: &Block,
    ctx: &mut dyn EvalContext,
) -> Result<Column> {
    let left_expr = left;
    let Ok(left_type) = expression_type(left, block) else {
        let fallback_expr = if or {
            EvalExpr::Or(Box::new(left.clone()), Box::new(right.clone()))
        } else {
            EvalExpr::And(Box::new(left.clone()), Box::new(right.clone()))
        };
        return eval_fallback(&fallback_expr, ty, block, ctx);
    };
    let left = eval_block(left, &left_type, block, ctx)?;
    // A uniform comparison needs no row map. On a neutral block the right
    // predicate already produces the canonical SQL truth values.
    if matches!(ty, DataType::Bool | DataType::UInt8) && block.rows() != 0 {
        let uniform = if left.constant_value().is_some() {
            left.truth(0)
        } else if let Some((buffer, selection)) = left.buffer()
            && let view = buffer.view()
            && view.nulls.is_none()
            && let ColumnView::UInt8(bytes) = view.values
            && let Some(mask) = selection.contiguous(bytes)
        {
            let first = mask[0] != 0;
            let same = if first {
                !mask.contains(&0)
            } else {
                mask.iter().all(|&v| v == 0)
            };
            same.then_some(first)
        } else {
            None
        };
        if let Some(value) = uniform {
            if value == or {
                return Ok(Column::constant(
                    ty.clone(),
                    Value::UInt64(u64::from(value)),
                    block.rows(),
                ));
            }
            if matches!(
                right,
                EvalExpr::Compare { .. } | EvalExpr::And(..) | EvalExpr::Or(..)
            ) && expression_type(right, block)? == *ty
            {
                return eval_block(right, ty, block, ctx);
            }
        }
        // When both arms are dense non-null byte masks and the right arm is pure and
        // infallible, evaluate `right` contiguously and bitwise-combine masks instead of
        // scattering through `RowSelection::Indices` and `truths()`.
        if is_pure_non_null_bool(right, block)
            && let Some((buffer, selection)) = left.buffer()
            && let view = buffer.view()
            && view.nulls.is_none()
            && let ColumnView::UInt8(bytes) = view.values
            && let Some(l_mask) = selection.contiguous(bytes)
        {
            let sample_len = l_mask.len().min(64);
            let sample_true = l_mask[..sample_len].iter().filter(|&&b| b != 0).count();
            let dense_beneficial = if or {
                sample_true * 4 <= sample_len * 3
            } else {
                sample_true * 4 >= sample_len
            };
            if dense_beneficial {
                let right_type = expression_type(right, block)?;
                let right_col = eval_block(right, &right_type, block, ctx)?;
                if let Some((rbuf, rsel)) = right_col.buffer()
                    && let rview = rbuf.view()
                    && rview.nulls.is_none()
                    && let ColumnView::UInt8(rbytes) = rview.values
                    && let Some(r_mask) = rsel.contiguous(rbytes)
                {
                    let combined: Vec<u8> = if or {
                        l_mask
                            .iter()
                            .zip(r_mask)
                            .map(|(&a, &b)| u8::from((a != 0) | (b != 0)))
                            .collect()
                    } else {
                        l_mask
                            .iter()
                            .zip(r_mask)
                            .map(|(&a, &b)| u8::from((a != 0) & (b != 0)))
                            .collect()
                    };
                    return Ok(Column::new(Arc::new(ColumnBuffer::from_u8(ty, combined)?)));
                }
            }
        }
    }
    let mut truths = left.truths();
    let decisive = if or { Some(true) } else { Some(false) };
    let pending = truths
        .iter()
        .enumerate()
        .filter(|(_, truth)| **truth != decisive)
        .map(|(row, _)| row as u32)
        .collect::<Vec<_>>();
    if !pending.is_empty() {
        let Ok(right_type) = expression_type(right, block) else {
            let fallback_expr = if or {
                EvalExpr::Or(Box::new(left_expr.clone()), Box::new(right.clone()))
            } else {
                EvalExpr::And(Box::new(left_expr.clone()), Box::new(right.clone()))
            };
            return eval_fallback(&fallback_expr, ty, block, ctx);
        };
        let pending: Arc<[u32]> = pending.into();
        let selected = block.selected(RowSelection::indices(Arc::clone(&pending)))?;
        let right = eval_block(right, &right_type, &selected, ctx)?;
        let right_truths = right.truths();
        for (position, &row) in pending.iter().enumerate() {
            let value = right_truths[position];
            truths[row as usize] = if or {
                or3(truths[row as usize], value)
            } else {
                and3(truths[row as usize], value)
            };
        }
    }
    if matches!(ty, DataType::Bool | DataType::UInt8) {
        let flags = truths
            .into_iter()
            .map(|truth| u8::from(truth == Some(true)))
            .collect();
        return Ok(Column::new(Arc::new(ColumnBuffer::from_u8(ty, flags)?)));
    }
    let mut output = ColumnBuffer::new(ty);
    output.reserve(block.rows());
    for truth in truths {
        push_truth(&mut output, truth)?;
    }
    Ok(Column::new(Arc::new(output)))
}

fn logic(op: LogicalOp, args: &[Column], ty: &DataType, rows: usize) -> Result<Column> {
    let mut output = ColumnBuffer::new(ty);
    output.reserve(rows);
    for row in 0..rows {
        let value = match op {
            LogicalOp::And => args.iter().map(|arg| arg.truth(row)).fold(Some(true), and3),
            LogicalOp::Or => args.iter().map(|arg| arg.truth(row)).fold(Some(false), or3),
            LogicalOp::Xor => args.iter().try_fold(false, |state, arg| {
                arg.truth(row).map(|truth| state ^ truth)
            }),
            LogicalOp::Not => args[0].truth(row).map(|truth| !truth),
        };
        push_truth(&mut output, value)?;
    }
    Ok(Column::new(Arc::new(output)))
}

fn null_test(column: &Column, negated: bool, ty: &DataType) -> Result<Column> {
    let mut output = ColumnBuffer::new(ty);
    output.reserve(column.len());
    for row in 0..column.len() {
        output.push_u64(u64::from(column.is_null(row) != negated))?;
    }
    Ok(Column::new(Arc::new(output)))
}

fn push_truth(output: &mut ColumnBuffer, truth: Option<bool>) -> Result<()> {
    match truth {
        Some(value) => output.push_u64(u64::from(value)),
        None => {
            output.push_default();
            Ok(())
        }
    }
}

/* ============================================================================
 * L1-chunked zero-allocation Float64 expression and predicate engine.
 * ============================================================================ */

const F64_CHUNK: usize = 256;
const MAX_F64_OPS: usize = 14;
const MAX_BOOL_OPS: usize = 12;

#[derive(Clone, Copy)]
enum F64Src<'a> {
    Reg(u8),
    Col(&'a [f64]),
    Const(f64),
}

#[derive(Clone, Copy)]
enum F64Op<'a> {
    Add(F64Src<'a>, F64Src<'a>),
    Sub(F64Src<'a>, F64Src<'a>),
    Mul(F64Src<'a>, F64Src<'a>),
    Div(F64Src<'a>, F64Src<'a>),
    Least2(F64Src<'a>, F64Src<'a>),
    Greatest2(F64Src<'a>, F64Src<'a>),
    Abs(F64Src<'a>),
    Floor(F64Src<'a>),
    Ceil(F64Src<'a>),
    Trunc(F64Src<'a>),
}

#[derive(Clone, Copy)]
enum BoolOp<'a> {
    Cmp(ComparisonOp, F64Src<'a>, F64Src<'a>),
    And(u8, u8),
    Or(u8, u8),
    Not(u8),
}

struct F64Program<'a> {
    fops: Vec<F64Op<'a>>,
    bops: Vec<BoolOp<'a>>,
}

impl<'a> F64Program<'a> {
    fn new() -> Self {
        Self {
            fops: Vec::with_capacity(8),
            bops: Vec::with_capacity(6),
        }
    }

    fn push_fop(&mut self, op: F64Op<'a>) -> Option<F64Src<'a>> {
        if self.fops.len() >= MAX_F64_OPS {
            return None;
        }
        let reg = self.fops.len() as u8;
        self.fops.push(op);
        Some(F64Src::Reg(reg))
    }

    fn push_bop(&mut self, op: BoolOp<'a>) -> Option<u8> {
        if self.bops.len() >= MAX_BOOL_OPS {
            return None;
        }
        let reg = self.bops.len() as u8;
        self.bops.push(op);
        Some(reg)
    }

    fn compile_f64(&mut self, expr: &EvalExpr, block: &'a Block) -> Option<F64Src<'a>> {
        match expr {
            EvalExpr::Column(reg) => {
                let col = block.column(*reg).ok()?;
                let (slice, None) = dense_float_with_nulls(col)? else {
                    return None;
                };
                Some(F64Src::Col(slice))
            }
            EvalExpr::Literal(lit) => Some(F64Src::Const(exact_f64_literal(lit)?)),
            EvalExpr::Arith {
                op,
                call,
                left,
                right,
            } if *call.result_type() == DataType::Float64
                && matches!(
                    op,
                    ArithmeticOp::Plus
                        | ArithmeticOp::Minus
                        | ArithmeticOp::Multiply
                        | ArithmeticOp::Divide
                ) =>
            {
                let types = call.arg_types();
                if types.len() != 2 {
                    return None;
                }
                let ok_arg = |ty: &DataType, e: &EvalExpr| {
                    *ty == DataType::Float64
                        || (ty.is_integer() && matches!(e, EvalExpr::Literal(_)))
                };
                if !ok_arg(&types[0], left) || !ok_arg(&types[1], right) {
                    return None;
                }
                let a = self.compile_f64(left, block)?;
                let b = self.compile_f64(right, block)?;
                let fop = match op {
                    ArithmeticOp::Plus => F64Op::Add(a, b),
                    ArithmeticOp::Minus => F64Op::Sub(a, b),
                    ArithmeticOp::Multiply => F64Op::Mul(a, b),
                    ArithmeticOp::Divide => F64Op::Div(a, b),
                    _ => return None,
                };
                self.push_fop(fop)
            }
            EvalExpr::Func { kernel, args, .. } => {
                let (name, types, _) = kernel.signature()?;
                if args.len() == 1 && types == [DataType::Float64] {
                    let a = self.compile_f64(&args[0], block)?;
                    let fop = if name.eq_ignore_ascii_case("abs") {
                        F64Op::Abs(a)
                    } else if name.eq_ignore_ascii_case("floor") {
                        F64Op::Floor(a)
                    } else if name.eq_ignore_ascii_case("ceil")
                        || name.eq_ignore_ascii_case("ceiling")
                    {
                        F64Op::Ceil(a)
                    } else if name.eq_ignore_ascii_case("trunc")
                        || name.eq_ignore_ascii_case("truncate")
                    {
                        F64Op::Trunc(a)
                    } else {
                        return None;
                    };
                    return self.push_fop(fop);
                }
                if args.len() == 2 && types == [DataType::Float64, DataType::Float64] {
                    let greatest = if name.eq_ignore_ascii_case("greatest") {
                        true
                    } else if name.eq_ignore_ascii_case("least") {
                        false
                    } else {
                        return None;
                    };
                    let a = self.compile_f64(&args[0], block)?;
                    let b = self.compile_f64(&args[1], block)?;
                    let fop = if greatest {
                        F64Op::Greatest2(a, b)
                    } else {
                        F64Op::Least2(a, b)
                    };
                    return self.push_fop(fop);
                }
                None
            }
            _ => None,
        }
    }

    fn compile_bool(&mut self, expr: &EvalExpr, block: &'a Block) -> Option<u8> {
        match expr {
            EvalExpr::Compare {
                op,
                null_safe: false,
                left,
                right,
                call,
            } => {
                let types = call.arg_types();
                if types.len() != 2 {
                    return None;
                }
                let ok_arg = |ty: &DataType, e: &EvalExpr| {
                    *ty == DataType::Float64
                        || (ty.is_integer() && matches!(e, EvalExpr::Literal(_)))
                };
                if !ok_arg(&types[0], left) || !ok_arg(&types[1], right) {
                    return None;
                }
                // At least one side must be Float64 so we never misclassify integer comparisons.
                if types[0] != DataType::Float64 && types[1] != DataType::Float64 {
                    return None;
                }
                let a = self.compile_f64(left, block)?;
                let b = self.compile_f64(right, block)?;
                self.push_bop(BoolOp::Cmp(*op, a, b))
            }
            EvalExpr::And(l, r) => {
                let a = self.compile_bool(l, block)?;
                let b = self.compile_bool(r, block)?;
                self.push_bop(BoolOp::And(a, b))
            }
            EvalExpr::Or(l, r) => {
                let a = self.compile_bool(l, block)?;
                let b = self.compile_bool(r, block)?;
                self.push_bop(BoolOp::Or(a, b))
            }
            EvalExpr::Logic {
                op: LogicalOp::Not,
                args,
                ..
            } if args.len() == 1 => {
                let a = self.compile_bool(&args[0], block)?;
                self.push_bop(BoolOp::Not(a))
            }
            _ => None,
        }
    }

    #[inline(always)]
    fn eval_fops_chunk(
        &self,
        base: usize,
        len: usize,
        fregs: &mut [[f64; F64_CHUNK]; MAX_F64_OPS],
    ) {
        macro_rules! bin_op {
            ($dst:expr, $a:expr, $b:expr, $len:expr, $base:expr, $fregs:expr, |$x:ident, $y:ident| $body:expr) => {
                match ($a, $b) {
                    (F64Src::Col(sa), F64Src::Col(sb)) => {
                        let xa = &sa[$base..$base + $len];
                        let xb = &sb[$base..$base + $len];
                        let out = &mut $fregs[$dst][..$len];
                        for i in 0..$len {
                            let $x = xa[i];
                            let $y = xb[i];
                            out[i] = $body;
                        }
                    }
                    (F64Src::Col(sa), F64Src::Const($y)) => {
                        let xa = &sa[$base..$base + $len];
                        let out = &mut $fregs[$dst][..$len];
                        for i in 0..$len {
                            let $x = xa[i];
                            out[i] = $body;
                        }
                    }
                    (F64Src::Const($x), F64Src::Col(sb)) => {
                        let xb = &sb[$base..$base + $len];
                        let out = &mut $fregs[$dst][..$len];
                        for i in 0..$len {
                            let $y = xb[i];
                            out[i] = $body;
                        }
                    }
                    (F64Src::Col(sa), F64Src::Reg(rb)) => {
                        let xa = &sa[$base..$base + $len];
                        let (lo, hi) = $fregs.split_at_mut($dst);
                        let xb = &lo[rb as usize][..$len];
                        let out = &mut hi[0][..$len];
                        for i in 0..$len {
                            let $x = xa[i];
                            let $y = xb[i];
                            out[i] = $body;
                        }
                    }
                    (F64Src::Reg(ra), F64Src::Col(sb)) => {
                        let xb = &sb[$base..$base + $len];
                        let (lo, hi) = $fregs.split_at_mut($dst);
                        let xa = &lo[ra as usize][..$len];
                        let out = &mut hi[0][..$len];
                        for i in 0..$len {
                            let $x = xa[i];
                            let $y = xb[i];
                            out[i] = $body;
                        }
                    }
                    (F64Src::Reg(ra), F64Src::Const($y)) => {
                        let (lo, hi) = $fregs.split_at_mut($dst);
                        let xa = &lo[ra as usize][..$len];
                        let out = &mut hi[0][..$len];
                        for i in 0..$len {
                            let $x = xa[i];
                            out[i] = $body;
                        }
                    }
                    (F64Src::Const($x), F64Src::Reg(rb)) => {
                        let (lo, hi) = $fregs.split_at_mut($dst);
                        let xb = &lo[rb as usize][..$len];
                        let out = &mut hi[0][..$len];
                        for i in 0..$len {
                            let $y = xb[i];
                            out[i] = $body;
                        }
                    }
                    (F64Src::Reg(ra), F64Src::Reg(rb)) => {
                        let (lo, hi) = $fregs.split_at_mut($dst);
                        let xa = &lo[ra as usize][..$len];
                        let xb = &lo[rb as usize][..$len];
                        let out = &mut hi[0][..$len];
                        for i in 0..$len {
                            let $x = xa[i];
                            let $y = xb[i];
                            out[i] = $body;
                        }
                    }
                    (F64Src::Const($x), F64Src::Const($y)) => {
                        let v = $body;
                        $fregs[$dst][..$len].fill(v);
                    }
                }
            };
        }
        macro_rules! un_op {
            ($dst:expr, $a:expr, $len:expr, $base:expr, $fregs:expr, |$x:ident| $body:expr) => {
                match $a {
                    F64Src::Col(sa) => {
                        let xa = &sa[$base..$base + $len];
                        let out = &mut $fregs[$dst][..$len];
                        for i in 0..$len {
                            let $x = xa[i];
                            out[i] = $body;
                        }
                    }
                    F64Src::Reg(ra) => {
                        let (lo, hi) = $fregs.split_at_mut($dst);
                        let xa = &lo[ra as usize][..$len];
                        let out = &mut hi[0][..$len];
                        for i in 0..$len {
                            let $x = xa[i];
                            out[i] = $body;
                        }
                    }
                    F64Src::Const($x) => {
                        $fregs[$dst][..$len].fill($body);
                    }
                }
            };
        }
        for (dst, &op) in self.fops.iter().enumerate() {
            match op {
                F64Op::Add(a, b) => bin_op!(dst, a, b, len, base, fregs, |x, y| x + y),
                F64Op::Sub(a, b) => bin_op!(dst, a, b, len, base, fregs, |x, y| x - y),
                F64Op::Mul(a, b) => bin_op!(dst, a, b, len, base, fregs, |x, y| x * y),
                F64Op::Div(a, b) => bin_op!(dst, a, b, len, base, fregs, |x, y| x / y),
                F64Op::Least2(a, b) => {
                    bin_op!(dst, a, b, len, base, fregs, |x, y| if x < y {
                        x
                    } else {
                        y
                    })
                }
                F64Op::Greatest2(a, b) => {
                    bin_op!(dst, a, b, len, base, fregs, |x, y| if x > y {
                        x
                    } else {
                        y
                    })
                }
                F64Op::Abs(a) => un_op!(dst, a, len, base, fregs, |x| x.abs()),
                F64Op::Floor(a) => un_op!(dst, a, len, base, fregs, |x| x.floor()),
                F64Op::Ceil(a) => un_op!(dst, a, len, base, fregs, |x| x.ceil()),
                F64Op::Trunc(a) => un_op!(dst, a, len, base, fregs, |x| x.trunc()),
            }
        }
    }

    #[inline(always)]
    fn eval_bops_chunk(
        &self,
        base: usize,
        len: usize,
        fregs: &[[f64; F64_CHUNK]; MAX_F64_OPS],
        bregs: &mut [[u8; F64_CHUNK]; MAX_BOOL_OPS],
    ) {
        macro_rules! cmp_src {
            ($out:expr, $a:expr, $b:expr, $len:expr, $base:expr, $fregs:expr, $op:tt) => {
                match ($a, $b) {
                    (F64Src::Col(sa), F64Src::Col(sb)) => {
                        let xa = &sa[$base..$base + $len];
                        let xb = &sb[$base..$base + $len];
                        for i in 0..$len {
                            $out[i] = u8::from(xa[i] $op xb[i]);
                        }
                    }
                    (F64Src::Col(sa), F64Src::Reg(rb)) => {
                        let xa = &sa[$base..$base + $len];
                        let xb = &$fregs[rb as usize][..$len];
                        for i in 0..$len {
                            $out[i] = u8::from(xa[i] $op xb[i]);
                        }
                    }
                    (F64Src::Reg(ra), F64Src::Col(sb)) => {
                        let xa = &$fregs[ra as usize][..$len];
                        let xb = &sb[$base..$base + $len];
                        for i in 0..$len {
                            $out[i] = u8::from(xa[i] $op xb[i]);
                        }
                    }
                    (F64Src::Reg(ra), F64Src::Reg(rb)) => {
                        let xa = &$fregs[ra as usize][..$len];
                        let xb = &$fregs[rb as usize][..$len];
                        for i in 0..$len {
                            $out[i] = u8::from(xa[i] $op xb[i]);
                        }
                    }
                    (F64Src::Col(sa), F64Src::Const(y)) => {
                        let xa = &sa[$base..$base + $len];
                        for i in 0..$len {
                            $out[i] = u8::from(xa[i] $op y);
                        }
                    }
                    (F64Src::Const(x), F64Src::Col(sb)) => {
                        let xb = &sb[$base..$base + $len];
                        for i in 0..$len {
                            $out[i] = u8::from(x $op xb[i]);
                        }
                    }
                    (F64Src::Reg(ra), F64Src::Const(y)) => {
                        let xa = &$fregs[ra as usize][..$len];
                        for i in 0..$len {
                            $out[i] = u8::from(xa[i] $op y);
                        }
                    }
                    (F64Src::Const(x), F64Src::Reg(rb)) => {
                        let xb = &$fregs[rb as usize][..$len];
                        for i in 0..$len {
                            $out[i] = u8::from(x $op xb[i]);
                        }
                    }
                    (F64Src::Const(x), F64Src::Const(y)) => {
                        $out[..$len].fill(u8::from(x $op y));
                    }
                }
            };
        }
        for (dst, &op) in self.bops.iter().enumerate() {
            match op {
                BoolOp::Cmp(cmp, a, b) => {
                    let out = &mut bregs[dst][..len];
                    match cmp {
                        ComparisonOp::Less => cmp_src!(out, a, b, len, base, fregs, <),
                        ComparisonOp::LessOrEquals => cmp_src!(out, a, b, len, base, fregs, <=),
                        ComparisonOp::Greater => cmp_src!(out, a, b, len, base, fregs, >),
                        ComparisonOp::GreaterOrEquals => cmp_src!(out, a, b, len, base, fregs, >=),
                        ComparisonOp::Equals => cmp_src!(out, a, b, len, base, fregs, ==),
                        ComparisonOp::NotEquals => cmp_src!(out, a, b, len, base, fregs, !=),
                    }
                }
                BoolOp::And(a, b) => {
                    let (lo, hi) = bregs.split_at_mut(dst);
                    let ba = &lo[a as usize][..len];
                    let bb = &lo[b as usize][..len];
                    let out = &mut hi[0][..len];
                    for i in 0..len {
                        out[i] = ba[i] & bb[i];
                    }
                }
                BoolOp::Or(a, b) => {
                    let (lo, hi) = bregs.split_at_mut(dst);
                    let ba = &lo[a as usize][..len];
                    let bb = &lo[b as usize][..len];
                    let out = &mut hi[0][..len];
                    for i in 0..len {
                        out[i] = ba[i] | bb[i];
                    }
                }
                BoolOp::Not(a) => {
                    let (lo, hi) = bregs.split_at_mut(dst);
                    let ba = &lo[a as usize][..len];
                    let out = &mut hi[0][..len];
                    for i in 0..len {
                        out[i] = 1 - ba[i];
                    }
                }
            }
        }
    }
}

#[inline(never)]
fn run_count_f64_pred(prog: &F64Program<'_>, out_reg: u8, rows: usize) -> usize {
    let mut fregs = [[0.0f64; F64_CHUNK]; MAX_F64_OPS];
    let mut bregs = [[0u8; F64_CHUNK]; MAX_BOOL_OPS];
    let mut total = 0usize;
    let mut base = 0usize;
    while base < rows {
        let len = (rows - base).min(F64_CHUNK);
        prog.eval_fops_chunk(base, len, &mut fregs);
        prog.eval_bops_chunk(base, len, &fregs, &mut bregs);
        let mask = &bregs[out_reg as usize][..len];
        let mut chunk_sum = 0u32;
        for &b in mask {
            chunk_sum += u32::from(b);
        }
        total += chunk_sum as usize;
        base += len;
    }
    total
}

#[inline(never)]
fn run_eval_f64_pred(prog: &F64Program<'_>, out_reg: u8, rows: usize) -> Vec<u8> {
    let mut fregs = [[0.0f64; F64_CHUNK]; MAX_F64_OPS];
    let mut bregs = [[0u8; F64_CHUNK]; MAX_BOOL_OPS];
    let mut out = vec![0u8; rows];
    let mut base = 0usize;
    while base < rows {
        let len = (rows - base).min(F64_CHUNK);
        prog.eval_fops_chunk(base, len, &mut fregs);
        prog.eval_bops_chunk(base, len, &fregs, &mut bregs);
        out[base..base + len].copy_from_slice(&bregs[out_reg as usize][..len]);
        base += len;
    }
    out
}

#[inline(never)]
fn run_eval_f64_div_nullif(
    prog: &F64Program<'_>,
    num: F64Src<'_>,
    den: F64Src<'_>,
    bound: f64,
    rows: usize,
) -> (Vec<f64>, Vec<u8>) {
    let mut fregs = [[0.0f64; F64_CHUNK]; MAX_F64_OPS];
    let mut values = vec![0.0f64; rows];
    let mut nulls = vec![0u8; rows];
    let mut base = 0usize;
    while base < rows {
        let len = (rows - base).min(F64_CHUNK);
        prog.eval_fops_chunk(base, len, &mut fregs);
        let n_slice: &[f64] = match num {
            F64Src::Col(s) => &s[base..base + len],
            F64Src::Reg(r) => &fregs[r as usize][..len],
            F64Src::Const(_) => &[],
        };
        let d_slice: &[f64] = match den {
            F64Src::Col(s) => &s[base..base + len],
            F64Src::Reg(r) => &fregs[r as usize][..len],
            F64Src::Const(_) => &[],
        };
        let dst_v = &mut values[base..base + len];
        let dst_n = &mut nulls[base..base + len];
        match (num, den) {
            (F64Src::Const(nc), F64Src::Const(dc)) => {
                dst_v.fill(nc / dc);
                dst_n.fill(u8::from(dc == bound));
            }
            (F64Src::Const(nc), _) => {
                for i in 0..len {
                    let d = d_slice[i];
                    dst_v[i] = nc / d;
                    dst_n[i] = u8::from(d == bound);
                }
            }
            (_, F64Src::Const(dc)) => {
                let is_null = u8::from(dc == bound);
                dst_n.fill(is_null);
                for i in 0..len {
                    dst_v[i] = n_slice[i] / dc;
                }
            }
            _ => {
                for i in 0..len {
                    let d = d_slice[i];
                    dst_v[i] = n_slice[i] / d;
                    dst_n[i] = u8::from(d == bound);
                }
            }
        }
        base += len;
    }
    (values, nulls)
}

#[inline(never)]
fn run_reduce_f64_sum_count(prog: &F64Program<'_>, src: F64Src<'_>, rows: usize) -> (f64, u64) {
    let mut fregs = [[0.0f64; F64_CHUNK]; MAX_F64_OPS];
    let mut s0 = 0.0f64;
    let mut s1 = 0.0f64;
    let mut s2 = 0.0f64;
    let mut s3 = 0.0f64;
    let mut base = 0usize;
    while base < rows {
        let len = (rows - base).min(F64_CHUNK);
        prog.eval_fops_chunk(base, len, &mut fregs);
        let slice: &[f64] = match src {
            F64Src::Col(s) => &s[base..base + len],
            F64Src::Reg(r) => &fregs[r as usize][..len],
            F64Src::Const(c) => {
                s0 += c * (len as f64);
                base += len;
                continue;
            }
        };
        let (chunks, rem) = slice.as_chunks::<4>();
        for c in chunks {
            s0 += c[0];
            s1 += c[1];
            s2 += c[2];
            s3 += c[3];
        }
        for &v in rem {
            s0 += v;
        }
        base += len;
    }
    ((s0 + s1) + (s2 + s3), rows as u64)
}

#[inline(never)]
fn run_reduce_f64_div_nullif_sum_count(
    prog: &F64Program<'_>,
    num: F64Src<'_>,
    den: F64Src<'_>,
    bound: f64,
    rows: usize,
) -> (f64, u64) {
    let mut fregs = [[0.0f64; F64_CHUNK]; MAX_F64_OPS];
    let mut sum = 0.0f64;
    let mut count = 0u64;
    let mut base = 0usize;
    while base < rows {
        let len = (rows - base).min(F64_CHUNK);
        prog.eval_fops_chunk(base, len, &mut fregs);
        let n_slice: &[f64] = match num {
            F64Src::Col(s) => &s[base..base + len],
            F64Src::Reg(r) => &fregs[r as usize][..len],
            F64Src::Const(_) => &[],
        };
        let d_slice: &[f64] = match den {
            F64Src::Col(s) => &s[base..base + len],
            F64Src::Reg(r) => &fregs[r as usize][..len],
            F64Src::Const(_) => &[],
        };
        match (num, den) {
            (F64Src::Const(nc), F64Src::Const(dc)) => {
                if dc != bound {
                    sum += (nc / dc) * (len as f64);
                    count += len as u64;
                }
            }
            (F64Src::Const(nc), _) => {
                for &d in d_slice {
                    if d != bound {
                        sum += nc / d;
                        count += 1;
                    }
                }
            }
            (_, F64Src::Const(dc)) => {
                if dc != bound {
                    for &n in n_slice {
                        sum += n / dc;
                    }
                    count += len as u64;
                }
            }
            _ => {
                for i in 0..len {
                    let d = d_slice[i];
                    if d != bound {
                        sum += n_slice[i] / d;
                        count += 1;
                    }
                }
            }
        }
        base += len;
    }
    (sum, count)
}

/**
 * Count rows matching a pure non-null `Float64` boolean expression tree in L1-resident
 * 256-row stack chunks with zero heap allocations.
 */
fn count_dense_f64_predicate(expr: &EvalExpr, block: &Block) -> Option<usize> {
    let rows = block.rows();
    if rows == 0 {
        return None;
    }
    let mut prog = F64Program::new();
    let out_reg = prog.compile_bool(expr, block)?;
    Some(run_count_f64_pred(&prog, out_reg, rows))
}

/**
 * Evaluate a compound pure non-null `Float64` predicate tree into a `UInt8`/`Bool` mask
 * column in 256-row L1 chunks without allocating intermediate float or mask vectors.
 */
fn eval_dense_f64_predicate(
    expr: &EvalExpr,
    ty: &DataType,
    block: &Block,
    allow_single_cmp: bool,
) -> Result<Option<Column>> {
    let rows = block.rows();
    if rows == 0 {
        return Ok(None);
    }
    let mut prog = F64Program::new();
    let Some(out_reg) = prog.compile_bool(expr, block) else {
        return Ok(None);
    };
    // Skip trivial single column-vs-column/const comparisons unless a computed float op
    // or boolean connective is fused, so existing specialized single-compare paths stay primary.
    if !allow_single_cmp && prog.fops.is_empty() && prog.bops.len() <= 1 {
        return Ok(None);
    }
    let mask = run_eval_f64_pred(&prog, out_reg, rows);
    Ok(Some(Column::new(Arc::new(ColumnBuffer::from_u8(
        ty, mask,
    )?))))
}

fn eval_dense_f64_div_nullif(
    num_expr: &EvalExpr,
    den_expr: &EvalExpr,
    bound: f64,
    block: &Block,
) -> Result<Option<Column>> {
    let rows = block.rows();
    if rows == 0 {
        return Ok(None);
    }
    let mut prog = F64Program::new();
    let Some(num) = prog.compile_f64(num_expr, block) else {
        return Ok(None);
    };
    let Some(den) = prog.compile_f64(den_expr, block) else {
        return Ok(None);
    };
    let (values, nulls) = run_eval_f64_div_nullif(&prog, num, den, bound, rows);
    Ok(Some(Column::new(Arc::new(
        ColumnBuffer::from_f64(values).with_numeric_nulls(nulls)?,
    ))))
}

/**
 * Reduce a compound pure non-null `Float64` expression — or `num / nullIf(den, const)` —
 * directly to `(sum, non_null_count)` in 256-row L1 chunks with zero heap allocations.
 *
 * Returns `None` for bare columns/literals (which already have zero-allocation slice kernels)
 * or unsupported expression shapes.
 */
pub fn reduce_dense_f64_sum_count(expr: &EvalExpr, block: &Block) -> Option<(f64, u64)> {
    let rows = block.rows();
    if rows == 0 {
        return None;
    }
    if let EvalExpr::Arith {
        op: ArithmeticOp::Divide,
        call,
        left,
        right,
    } = expr
        && call.result_type().is_nullable()
        && call.result_type().remove_nullable() == &DataType::Float64
        && let EvalExpr::NullIf {
            left: subject,
            right: bound,
            call: equality,
        } = right.as_ref()
        && equality.arg_types()[0] == DataType::Float64
        && (equality.arg_types()[1] == DataType::Float64 || equality.arg_types()[1].is_integer())
        && let EvalExpr::Literal(lit) = bound.as_ref()
        && let Some(bound_val) = exact_f64_literal(lit)
    {
        let mut prog = F64Program::new();
        let num = prog.compile_f64(left, block)?;
        let den = prog.compile_f64(subject, block)?;
        return Some(run_reduce_f64_div_nullif_sum_count(
            &prog, num, den, bound_val, rows,
        ));
    }
    if matches!(expr, EvalExpr::Column(_) | EvalExpr::Literal(_)) {
        return None;
    }
    let mut prog = F64Program::new();
    let src = prog.compile_f64(expr, block)?;
    if prog.fops.is_empty() {
        return None;
    }
    Some(run_reduce_f64_sum_count(&prog, src, rows))
}

/** Conservative check that `expr` is total (cannot error) and produces a non-null boolean. */
fn is_pure_non_null_bool(expr: &EvalExpr, block: &Block) -> bool {
    match expr {
        EvalExpr::And(l, r) | EvalExpr::Or(l, r) => {
            is_pure_non_null_bool(l, block) && is_pure_non_null_bool(r, block)
        }
        EvalExpr::Compare {
            null_safe: false,
            left,
            right,
            call,
            ..
        } => {
            call.arg_types().iter().all(|ty| !ty.holds_null())
                && is_pure_non_null_scalar(left, block)
                && is_pure_non_null_scalar(right, block)
        }
        _ => false,
    }
}

fn is_pure_non_null_scalar(expr: &EvalExpr, block: &Block) -> bool {
    match expr {
        EvalExpr::Column(reg) => block
            .column(*reg)
            .is_ok_and(|col| !col.data_type().holds_null()),
        EvalExpr::Literal(v) => !v.is_null(),
        EvalExpr::Arith {
            op,
            call,
            left,
            right,
        } => {
            matches!(
                op,
                ArithmeticOp::Plus | ArithmeticOp::Minus | ArithmeticOp::Multiply
            ) && *call.result_type() == DataType::Float64
                && !call.result_type().holds_null()
                && is_pure_non_null_scalar(left, block)
                && is_pure_non_null_scalar(right, block)
        }
        EvalExpr::Func { kernel, args, .. } => {
            let Some((name, types, _)) = kernel.signature() else {
                return false;
            };
            types.iter().all(|ty| *ty == DataType::Float64)
                && (name.eq_ignore_ascii_case("least")
                    || name.eq_ignore_ascii_case("greatest")
                    || name.eq_ignore_ascii_case("abs")
                    || name.eq_ignore_ascii_case("floor")
                    || name.eq_ignore_ascii_case("ceil")
                    || name.eq_ignore_ascii_case("ceiling")
                    || name.eq_ignore_ascii_case("trunc")
                    || name.eq_ignore_ascii_case("truncate"))
                && args.iter().all(|a| is_pure_non_null_scalar(a, block))
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_slots_reject_unicode_escape_overlap() {
        // `{"a":"\uD000"}` with slot at byte 9..10 (the digit inside `\uD_00`).
        // Probes `0` (`\uD000`) and `42` (`\uD4200`) are valid JSON, while runtime
        // value `8` produces illegal lone surrogate `\uD800`.
        let probe = br#"{"a":"\uD000"}"#;
        assert!(!json_slots_are_value_invariant(probe, &[(9, 10, true)]));

        // A slot immediately *after* a complete `\u0041` escape is safe.
        let after_escape = br#"{"a":"\u00410"}"#;
        assert!(json_slots_are_value_invariant(
            after_escape,
            &[(12, 13, true)]
        ));
    }

    #[test]
    fn parse_json_int_template_rejects_invalid_utf8_keys() {
        let bad_key = EvalExpr::Concat {
            left: Box::new(EvalExpr::Literal(Value::String(
                vec![b'{', b'"', 0xff, b'"', b':'].into_boxed_slice(),
            ))),
            right: Box::new(EvalExpr::Literal(Value::String(
                b"{}}".to_vec().into_boxed_slice(),
            ))),
        };
        assert!(parse_json_int_template(&bad_key).is_none());

        let valid_utf8_key = EvalExpr::Literal(Value::String(
            "{\"ключ\":{}}".as_bytes().to_vec().into_boxed_slice(),
        ));
        assert!(parse_json_int_template(&valid_utf8_key).is_some());
    }
}
