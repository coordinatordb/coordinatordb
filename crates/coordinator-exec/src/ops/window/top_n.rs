/*!
 * Streaming parallel partitioned Top-N for `ROW_NUMBER()` and ordered sliding windows.
 *
 * Avoids buffering and sorting full partitions when an outer filter bounds `row_number()`
 * (`WHERE rn <= K` / `QUALIFY rn <= K`) or when an outer `ORDER BY partition_key, ... LIMIT N`
 * caps the number of surviving rows per partition. Each worker keeps only a bounded heap of
 * winning rows per partition under the statement memory budget, breaking ties by global
 * scan-order sequence so parallel and sequential runs match bit-for-bit.
 */

use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrder};
use std::sync::{Arc, Mutex};

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, ColumnView};
use coordinator_expr::{EvalContext, EvalExpr, SortKey, eval_block};
use coordinator_functions::TableFunctionContext;
use coordinator_plan::{Window, WindowFunc, WindowFuncKind, runs_anywhere};
use coordinator_types::{
    Collation, ComparisonOp, DataType, Error, NullOrder, Result, Value, value_bytes,
};

use crate::context::EvalCtx;
use crate::env::Env;
use crate::executor::BlockCursor;
use crate::keys::{BlockKey, column_key, compare_key_lists};
use crate::memory::{MemoryTracker, Reservation};
use crate::ops::parallel::run_scan_workers;
use crate::runtime::Runtime;

/** Maximum per-partition rank bound eligible for row-heap streaming (`Filter(rn <= K)`). */
const MAX_TOP_N_BOUND: usize = 65_536;

/** Maximum `LIMIT` for row-extracting `ordered_row_number_top_n`; larger limits use columnar paths. */
const MAX_ORDERED_ROW_HEAP_LIMIT: usize = 4096;

/** Dense direct-index table cap for small unsigned partition keys (such as `Date`). */
const DENSE_PARTITION_LIMIT: usize = 65_536;

/** Sentinel label ID representing `NULL` in a nullable binary-string partition column. */
const NULL_STRING_LABEL: u64 = u64::MAX;

/** Upper bound and optional outer partition order for a bounded `ROW_NUMBER()` window. */
#[derive(Clone, Debug)]
pub(crate) struct RowNumberTopN {
    /** Maximum rows retained per partition (`row_number() <= per_partition`). */
    pub(crate) per_partition: usize,
    /**
     * When `Some((descending, null_order, total_limit))`, rows are also ordered by the single
     * partition key and `row_number() ASC` and truncated to `total_limit`, allowing partitions
     * past the cumulative cutoff to be skipped during the scan.
     */
    pub(crate) partition_limit: Option<(bool, NullOrder, usize)>,
    /**
     * Optional bitmask of input registers needed by the window and any fused outer projection,
     * allowing upstream join workers to skip materializing unused columns.
     */
    pub(crate) required: Option<Vec<bool>>,
}

/**
 * Extract an upper bound `K` on `row_number()` at register `win_reg` from `predicate`.
 *
 * Callers keep the original `BlockFilter` above the bounded window so exact equality,
 * strict inequality, `BETWEEN`, casts, and residual `AND` conjuncts preserve full SQL
 * semantics while only evaluating the surviving top-`K` rows per partition.
 *
 * # Returns
 *
 * `Some(k)` with `1 <= k <= MAX_TOP_N_BOUND` when `predicate` guarantees `row_number() <= k`,
 * or `None` when no small upper bound can be proved.
 */
pub(crate) fn row_number_filter_bound(predicate: &EvalExpr, win_reg: usize) -> Option<usize> {
    let bound = extract_upper_bound(predicate, win_reg)?;
    (1..=MAX_TOP_N_BOUND).contains(&bound).then_some(bound)
}

/**
 * Extract an exact `row_number() <= K` upper bound when `predicate` imposes ONLY an upper
 * bound on `win_reg` (no lower bound, no equality skipping ranks `1..K`, no residual `AND`
 * conjuncts), so `BlockWindowTopNCursor` can replace both the filter and outer sort.
 */
pub(crate) fn row_number_exact_upper_bound(predicate: &EvalExpr, win_reg: usize) -> Option<usize> {
    let EvalExpr::Compare {
        op,
        null_safe: false,
        left,
        right,
        ..
    } = predicate
    else {
        return None;
    };
    let bound = if is_win_column(left, win_reg)
        && matches!(op, ComparisonOp::Less | ComparisonOp::LessOrEquals)
        && let EvalExpr::Literal(lit) = right.as_ref()
    {
        literal_upper_bound(*op, lit, false)?
    } else if is_win_column(right, win_reg)
        && matches!(op, ComparisonOp::Greater | ComparisonOp::GreaterOrEquals)
        && let EvalExpr::Literal(lit) = left.as_ref()
    {
        literal_upper_bound(*op, lit, true)?
    } else {
        return None;
    };
    (1..=MAX_TOP_N_BOUND).contains(&bound).then_some(bound)
}

fn extract_upper_bound(expr: &EvalExpr, win_reg: usize) -> Option<usize> {
    match expr {
        EvalExpr::And(left, right) => match (
            extract_upper_bound(left, win_reg),
            extract_upper_bound(right, win_reg),
        ) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) | (None, Some(a)) => Some(a),
            (None, None) => None,
        },
        EvalExpr::Compare {
            op,
            null_safe: false,
            left,
            right,
            ..
        } => {
            if is_win_column(left, win_reg)
                && let EvalExpr::Literal(lit) = right.as_ref()
            {
                return literal_upper_bound(*op, lit, false);
            }
            if is_win_column(right, win_reg)
                && let EvalExpr::Literal(lit) = left.as_ref()
            {
                return literal_upper_bound(*op, lit, true);
            }
            None
        }
        EvalExpr::Between {
            negated: false,
            subject,
            high,
            ..
        } if is_win_column(subject, win_reg) => {
            let EvalExpr::Literal(lit) = high.as_ref() else {
                return None;
            };
            literal_upper_bound(ComparisonOp::LessOrEquals, lit, false)
        }
        _ => None,
    }
}

/** Match `Column(win_reg)` or a lossless numeric widening cast over it. */
fn is_win_column(expr: &EvalExpr, win_reg: usize) -> bool {
    match expr {
        EvalExpr::Column(r) => *r == win_reg,
        EvalExpr::Cast { caster, operand } => {
            matches!(
                caster.result_type(),
                DataType::UInt64
                    | DataType::Int64
                    | DataType::Int128
                    | DataType::UInt128
                    | DataType::Float64
            ) && is_win_column(operand, win_reg)
        }
        _ => false,
    }
}

fn literal_upper_bound(op: ComparisonOp, lit: &Value, flipped: bool) -> Option<usize> {
    let op = if flipped {
        match op {
            ComparisonOp::Equals => ComparisonOp::Equals,
            ComparisonOp::Less => ComparisonOp::Greater,
            ComparisonOp::LessOrEquals => ComparisonOp::GreaterOrEquals,
            ComparisonOp::Greater => ComparisonOp::Less,
            ComparisonOp::GreaterOrEquals => ComparisonOp::LessOrEquals,
            ComparisonOp::NotEquals => return None,
        }
    } else {
        op
    };
    let strict = match op {
        ComparisonOp::Equals | ComparisonOp::LessOrEquals => false,
        ComparisonOp::Less => true,
        _ => return None,
    };
    let max_rank: i128 = match lit {
        Value::UInt64(v) => {
            let v = i128::from(*v);
            if strict { v - 1 } else { v }
        }
        Value::Int64(v) => {
            let v = i128::from(*v);
            if strict { v - 1 } else { v }
        }
        Value::Float64(v) => {
            if !v.is_finite() {
                return None;
            }
            if strict {
                (v.ceil() as i128) - 1
            } else {
                v.floor() as i128
            }
        }
        _ => return None,
    };
    if max_rank < 1 {
        return None;
    }
    usize::try_from(max_rank).ok()
}

/** Check whether `w` is a single `ROW_NUMBER()` eligible for bounded streaming Top-N. */
pub(crate) fn can_stream_row_number_top_n(w: &Window) -> bool {
    let [wf] = w.functions.as_slice() else {
        return false;
    };
    matches!(wf.kind, WindowFuncKind::RowNumber)
        && wf.partition_by.iter().all(runs_anywhere)
        && wf.order_by.iter().all(|k| runs_anywhere(&k.expr))
}

/**
 * Return `true` when distinct partition hash keys of `ty` under `collation` can never compare
 * `Ordering::Equal` under `ORDER BY`.
 *
 * Floating-point types (and containers/unions that may hold them) violate this property because
 * `PARTITION BY` hashes exact bits (`-0.0` and `+0.0` form separate partitions, each starting at
 * `row_number() = 1`), whereas `ORDER BY` treats `-0.0` and `+0.0` as equal so rows from both
 * partitions must interleave by `row_number()` and any trailing sort keys. `Map` under a
 * non-binary collation similarly hashes its entries with binary keys while `ORDER BY` applies the
 * collation inside the map.
 */
fn partition_key_order_is_injective(ty: &DataType, collation: Collation) -> bool {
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
        | DataType::Decimal { .. }
        | DataType::String
        | DataType::FixedString(_)
        | DataType::Date
        | DataType::Date32
        | DataType::DateTime(_)
        | DataType::DateTime64(_, _)
        | DataType::Time
        | DataType::Time64(_)
        | DataType::Uuid
        | DataType::IPv4
        | DataType::IPv6
        | DataType::Enum8(_)
        | DataType::Enum16(_)
        | DataType::Interval(_) => true,
        DataType::LowCardinality(inner) | DataType::Array(inner) => {
            partition_key_order_is_injective(inner, collation)
        }
        DataType::Tuple(def) => def
            .elements
            .iter()
            .all(|element| partition_key_order_is_injective(element, collation)),
        DataType::Map(def) => {
            collation.is_binary()
                && partition_key_order_is_injective(&def.key, Collation::Binary)
                && partition_key_order_is_injective(&def.value, Collation::Binary)
        }
        _ => false,
    }
}

/**
 * Match an outer `ORDER BY partition_key [ASC|DESC], row_number() ASC LIMIT N` over a single
 * `ROW_NUMBER()` window, allowing the window operator to emit the exact ordered top-`N`
 * rows directly and replace the outer sort.
 */
pub(crate) fn ordered_row_number_top_n(
    w: &Window,
    keys: &[SortKey],
    retain: Option<usize>,
    win_col: usize,
) -> Option<RowNumberTopN> {
    let retain = retain.filter(|&n| (1..=MAX_ORDERED_ROW_HEAP_LIMIT).contains(&n))?;
    if !can_stream_row_number_top_n(w) {
        return None;
    }
    let wf = &w.functions[0];
    let [part_expr] = wf.partition_by.as_slice() else {
        return None;
    };
    if keys.len() < 2 {
        return None;
    }
    let part_key = &keys[0];
    let rank_key = &keys[1];
    if !coordinator_expr::same_expression(&part_key.expr, part_expr)
        || part_key.ty != wf.partition_types[0]
        || part_key.collation != wf.partition_collations[0]
        || part_key.ty.holds_null()
        || !partition_key_order_is_injective(&part_key.ty, part_key.collation)
    {
        return None;
    }
    if !matches!(rank_key.expr, EvalExpr::Column(r) if r == win_col) || rank_key.desc {
        return None;
    }
    Some(RowNumberTopN {
        per_partition: retain,
        partition_limit: Some((part_key.desc, part_key.order().null_order(), retain)),
        required: None,
    })
}

/**
 * Build a streaming bounded Top-N cursor for a single `ROW_NUMBER()` window.
 *
 * Returns `Ok(None)` when `w.input` has no block cursor so callers fall back cleanly to
 * the row executor instead of failing during execution.
 */
pub(crate) fn block_window_top_n<'e>(
    w: &'e Window,
    env: Env<'e>,
    input_schema: Arc<BlockSchema>,
    config: RowNumberTopN,
) -> Result<Option<Box<dyn BlockCursor + 'e>>> {
    if super::super::block::build(&w.input, env, &[])?.is_none() {
        return Ok(None);
    }
    let mut output_types = input_schema.types().to_vec();
    output_types.push(DataType::UInt64);
    let output_schema = Arc::new(BlockSchema::new(output_types));
    Ok(Some(Box::new(BlockWindowTopNCursor {
        w,
        env,
        input_schema,
        output_schema,
        config,
        output: None,
        held: None,
        position: 0,
        done: false,
    })))
}

struct BlockWindowTopNCursor<'e> {
    w: &'e Window,
    env: Env<'e>,
    input_schema: Arc<BlockSchema>,
    output_schema: Arc<BlockSchema>,
    config: RowNumberTopN,
    output: Option<Block>,
    held: Option<Reservation>,
    position: usize,
    done: bool,
}

impl BlockCursor for BlockWindowTopNCursor<'_> {
    fn schema(&self) -> Option<Arc<BlockSchema>> {
        Some(Arc::clone(&self.output_schema))
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        if self.done {
            return Ok(None);
        }
        if self.output.is_none() {
            let Some(block) = self.build(rt)? else {
                self.done = true;
                return Ok(None);
            };
            self.output = Some(block);
        }
        let output = self.output.as_ref().expect("top-n output built");
        let end = (self.position + 8192).min(output.rows());
        if self.position == 0 && end == output.rows() {
            self.done = true;
            return Ok(self.output.take());
        }
        let slice = output.slice(self.position..end)?;
        self.position = end;
        self.done = end == output.rows();
        if self.done {
            self.output.take();
        }
        Ok(Some(slice))
    }
}

/** Whether a type has a bijective non-null order-preserving `u64` encoding. */
fn fast_numeric_type(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Date
            | DataType::DateTime(_)
    )
}

/** Whether a type has a non-null unsigned integer partition key (direct `u64` key). */
fn fast_unsigned_partition_type(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date
            | DataType::DateTime(_)
    )
}

/** Whether a type is a binary string partition key (possibly nullable, interned into `u64` IDs). */
fn fast_string_partition_type(ty: &DataType) -> bool {
    matches!(
        ty.remove_nullable().remove_low_cardinality(),
        DataType::String | DataType::FixedString(_)
    )
}

#[inline]
fn encode_f64(v: f64, desc: bool, null_order: NullOrder) -> u64 {
    let encoded = if v.is_nan() {
        match null_order {
            NullOrder::Greatest => u64::MAX,
            NullOrder::Least => 0,
        }
    } else {
        let bits = if v == 0.0 { 0u64 } else { v.to_bits() };
        if (bits >> 63) != 0 {
            !bits
        } else {
            bits ^ (1u64 << 63)
        }
    };
    if desc { !encoded } else { encoded }
}

/**
 * Encode a non-null numeric column into order-preserving `u64` keys where unsigned `<`
 * matches `key`'s SQL sort order (including `DESC`, signed integers, and IEEE `NaN`).
 */
fn encode_numeric_column(column: &Column, key: &SortKey, out: &mut Vec<u64>) -> Result<()> {
    let n = column.len();
    out.clear();
    out.reserve(n);
    let desc = key.desc;
    let null_order = key.order().null_order();
    match column {
        Column::Constant { value, rows, .. } => {
            let encoded = encode_numeric_value(value, desc, null_order)?;
            out.resize(*rows, encoded);
            return Ok(());
        }
        Column::Buffer { values, selection } => {
            let view = values.view();
            macro_rules! encode_unsigned {
                ($slice:expr) => {
                    if let Some(dense) = selection.contiguous($slice) {
                        if desc {
                            out.extend(dense.iter().map(|&v| !(v as u64)));
                        } else {
                            out.extend(dense.iter().map(|&v| v as u64));
                        }
                    } else if desc {
                        for row in 0..n {
                            out.push(!($slice[selection.source_row(row)] as u64));
                        }
                    } else {
                        for row in 0..n {
                            out.push($slice[selection.source_row(row)] as u64);
                        }
                    }
                };
            }
            macro_rules! encode_signed {
                ($slice:expr) => {{
                    const SIGN: u64 = 1u64 << 63;
                    if let Some(dense) = selection.contiguous($slice) {
                        if desc {
                            out.extend(dense.iter().map(|&v| !((v as i64 as u64) ^ SIGN)));
                        } else {
                            out.extend(dense.iter().map(|&v| (v as i64 as u64) ^ SIGN));
                        }
                    } else if desc {
                        for row in 0..n {
                            out.push(!((($slice[selection.source_row(row)] as i64) as u64) ^ SIGN));
                        }
                    } else {
                        for row in 0..n {
                            out.push((($slice[selection.source_row(row)] as i64) as u64) ^ SIGN);
                        }
                    }
                }};
            }
            match view.values {
                ColumnView::UInt8(v) => encode_unsigned!(v),
                ColumnView::UInt16(v) => encode_unsigned!(v),
                ColumnView::UInt32(v) => encode_unsigned!(v),
                ColumnView::UInt64(v) => encode_unsigned!(v),
                ColumnView::Int8(v) => encode_signed!(v),
                ColumnView::Int16(v) => encode_signed!(v),
                ColumnView::Int32(v) => encode_signed!(v),
                ColumnView::Int64(v) => encode_signed!(v),
                ColumnView::Float32(v) => {
                    if let Some(dense) = selection.contiguous(v) {
                        out.extend(
                            dense
                                .iter()
                                .map(|&x| encode_f64(f64::from(x), desc, null_order)),
                        );
                    } else {
                        for row in 0..n {
                            out.push(encode_f64(
                                f64::from(v[selection.source_row(row)]),
                                desc,
                                null_order,
                            ));
                        }
                    }
                }
                ColumnView::Float64(v) => {
                    if let Some(dense) = selection.contiguous(v) {
                        out.extend(dense.iter().map(|&x| encode_f64(x, desc, null_order)));
                    } else {
                        for row in 0..n {
                            out.push(encode_f64(v[selection.source_row(row)], desc, null_order));
                        }
                    }
                }
                _ => {
                    for row in 0..n {
                        out.push(encode_numeric_value(&column.value(row)?, desc, null_order)?);
                    }
                }
            }
        }
    }
    Ok(())
}

fn encode_numeric_value(v: &Value, desc: bool, null_order: NullOrder) -> Result<u64> {
    let encoded = match v {
        Value::UInt64(x) => *x,
        Value::Int64(x) => (*x as u64) ^ (1u64 << 63),
        Value::Float64(x) => return Ok(encode_f64(*x, desc, null_order)),
        _ => {
            return Err(Error::internal(
                "unexpected non-numeric value in fast window top-n",
            ));
        }
    };
    Ok(if desc { !encoded } else { encoded })
}

/** Extract non-null unsigned partition keys into `out`. */
fn read_unsigned_column(column: &Column, out: &mut Vec<u64>) -> Result<()> {
    let n = column.len();
    out.clear();
    out.reserve(n);
    match column {
        Column::Constant { value, rows, .. } => {
            let Value::UInt64(v) = value else {
                return Err(Error::internal("expected unsigned constant partition key"));
            };
            out.resize(*rows, *v);
        }
        Column::Buffer { values, selection } => {
            let view = values.view();
            macro_rules! read_u {
                ($slice:expr) => {
                    if let Some(dense) = selection.contiguous($slice) {
                        out.extend(dense.iter().map(|&v| v as u64));
                    } else {
                        for row in 0..n {
                            out.push($slice[selection.source_row(row)] as u64);
                        }
                    }
                };
            }
            match view.values {
                ColumnView::UInt8(v) => read_u!(v),
                ColumnView::UInt16(v) => read_u!(v),
                ColumnView::UInt32(v) => read_u!(v),
                ColumnView::UInt64(v) => read_u!(v),
                _ => {
                    for row in 0..n {
                        out.push(column.as_u64(row).ok_or_else(|| {
                            Error::internal("expected unsigned partition key in fast top-n")
                        })?);
                    }
                }
            }
        }
    }
    Ok(())
}

/** Fill `out` in place with one surviving input row, reusing the existing `Vec` capacity. */
fn fill_row(block: &Block, row: usize, out: &mut Vec<Option<Value>>) -> Result<()> {
    out.clear();
    for col in block.columns() {
        out.push(match col {
            Some(c) => Some(c.value(row)?),
            None => None,
        });
    }
    Ok(())
}

/** Extract one surviving input row (only projected/present columns). */
fn extract_row(block: &Block, row: usize) -> Result<Vec<Option<Value>>> {
    let mut values = Vec::with_capacity(block.columns().len());
    fill_row(block, row, &mut values)?;
    Ok(values)
}

fn row_mem_bytes(row: &[Option<Value>]) -> u64 {
    std::mem::size_of_val(row) as u64
        + row
            .iter()
            .filter_map(|v| v.as_ref())
            .map(|v| value_bytes(v) as u64)
            .sum::<u64>()
}

/** Maximum number of projected non-null scalar columns stored inline without heap allocation. */
const INLINE_SCALAR_COLS: usize = 4;

/** Layout of up to `INLINE_SCALAR_COLS` non-null fixed-width projected columns in a block. */
#[derive(Clone, Copy, PartialEq, Eq)]
struct ScalarLayout {
    len: usize,
    cols: [usize; INLINE_SCALAR_COLS],
}

impl ScalarLayout {
    fn from_block(block: &Block, schema: &BlockSchema) -> Option<Self> {
        let mut cols = [0usize; INLINE_SCALAR_COLS];
        let mut len = 0usize;
        for (c, col) in block.columns().iter().enumerate() {
            let Some(col) = col else {
                continue;
            };
            if len >= INLINE_SCALAR_COLS {
                return None;
            }
            if !is_inline_scalar_type(&schema.types()[c]) {
                return None;
            }
            match col {
                Column::Constant { value, .. } if value.is_null() => return None,
                Column::Buffer { values, .. } if values.view().nulls.is_some() => return None,
                _ => {}
            }
            cols[len] = c;
            len += 1;
        }
        Some(Self { len, cols })
    }
}

fn is_inline_scalar_type(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Bool
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Date
            | DataType::DateTime(_)
    )
}

#[inline]
fn read_scalar_bits(col: &Column, row: usize) -> Option<u64> {
    match col {
        Column::Constant { value, .. } => match value {
            Value::UInt64(v) => Some(*v),
            Value::Int64(v) => Some(*v as u64),
            Value::Float64(v) => Some(v.to_bits()),
            _ => None,
        },
        Column::Buffer { values, selection } => {
            let src = selection.source_row(row);
            match values.view().values {
                ColumnView::UInt8(v) => Some(v[src] as u64),
                ColumnView::UInt16(v) => Some(v[src] as u64),
                ColumnView::UInt32(v) => Some(v[src] as u64),
                ColumnView::UInt64(v) => Some(v[src]),
                ColumnView::Int8(v) => Some((v[src] as i64) as u64),
                ColumnView::Int16(v) => Some((v[src] as i64) as u64),
                ColumnView::Int32(v) => Some((v[src] as i64) as u64),
                ColumnView::Int64(v) => Some(v[src] as u64),
                ColumnView::Float32(v) => Some(f64::from(v[src]).to_bits()),
                ColumnView::Float64(v) => Some(v[src].to_bits()),
                _ => None,
            }
        }
    }
}

#[inline]
fn extract_scalars(
    block: &Block,
    layout: &ScalarLayout,
    row: usize,
) -> Option<[u64; INLINE_SCALAR_COLS]> {
    let mut out = [0u64; INLINE_SCALAR_COLS];
    let cols = block.columns();
    for slot in 0..layout.len {
        let col = cols[layout.cols[slot]].as_ref()?;
        out[slot] = read_scalar_bits(col, row)?;
    }
    Some(out)
}

fn decode_scalar_value(ty: &DataType, bits: u64) -> Value {
    match ty {
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            Value::Int64(bits as i64)
        }
        DataType::Float32 | DataType::Float64 => Value::Float64(f64::from_bits(bits)),
        _ => Value::UInt64(bits),
    }
}

/** Compact payload for one retained row in `FastHeap`. */
enum FastRow {
    /** Up to 4 non-null fixed-width scalar columns stored inline with zero heap allocation. */
    Scalars([u64; INLINE_SCALAR_COLS]),
    /** General fallback for strings, nullable values, or wide projections. */
    Heap(Vec<Option<Value>>),
}

/** One retained row in the fast numeric top-K heap (ordered worst-first as a max-heap). */
struct FastEntry {
    k0: u64,
    k1: u64,
    seq: u128,
    row: FastRow,
    bytes: u64,
}

impl Ord for FastEntry {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        self.k0
            .cmp(&other.k0)
            .then_with(|| self.k1.cmp(&other.k1))
            .then_with(|| self.seq.cmp(&other.seq))
    }
}
impl PartialOrd for FastEntry {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for FastEntry {
    fn eq(&self, other: &Self) -> bool {
        self.k0 == other.k0 && self.k1 == other.k1 && self.seq == other.seq
    }
}
impl Eq for FastEntry {}

struct FastHeap {
    /** Leading key of the current K-th best element (`u64::MAX` while fewer than `k` rows). */
    worst_k0: u64,
    heap: BinaryHeap<FastEntry>,
}

impl FastHeap {
    fn new() -> Self {
        Self {
            worst_k0: u64::MAX,
            heap: BinaryHeap::new(),
        }
    }

    #[inline]
    fn could_accept(&self, k0: u64, k1: u64, seq: u128, limit: usize) -> bool {
        if self.heap.len() < limit {
            return true;
        }
        if k0 > self.worst_k0 {
            return false;
        }
        if k0 < self.worst_k0 {
            return true;
        }
        let top = self.heap.peek().expect("non-empty full heap");
        (k1, seq) < (top.k1, top.seq)
    }

    #[allow(clippy::too_many_arguments)]
    fn push_from_block(
        &mut self,
        k0: u64,
        k1: u64,
        seq: u128,
        block: &Block,
        row_idx: usize,
        layout: Option<&ScalarLayout>,
        limit: usize,
        held: &mut Reservation,
    ) -> Result<bool> {
        if self.heap.len() < limit {
            let (row, bytes) = if let Some(layout) = layout
                && let Some(bits) = extract_scalars(block, layout, row_idx)
            {
                (FastRow::Scalars(bits), size_of::<FastEntry>() as u64)
            } else {
                let values = extract_row(block, row_idx)?;
                let bytes = size_of::<FastEntry>() as u64 + row_mem_bytes(&values);
                (FastRow::Heap(values), bytes)
            };
            held.grow(bytes)?;
            self.heap.push(FastEntry {
                k0,
                k1,
                seq,
                row,
                bytes,
            });
            if self.heap.len() == limit {
                self.worst_k0 = self.heap.peek().expect("full heap").k0;
            }
            return Ok(true);
        }
        if !self.could_accept(k0, k1, seq, limit) {
            return Ok(false);
        }
        // Reuse the evicted row slot so repeated heap replacements do zero Vec heap allocations.
        let mut evicted = self.heap.pop().expect("full heap");
        let old_bytes = evicted.bytes;
        let new_bytes = if let Some(layout) = layout
            && let Some(bits) = extract_scalars(block, layout, row_idx)
        {
            evicted.row = FastRow::Scalars(bits);
            size_of::<FastEntry>() as u64
        } else {
            match &mut evicted.row {
                FastRow::Heap(values) => {
                    fill_row(block, row_idx, values)?;
                    size_of::<FastEntry>() as u64 + row_mem_bytes(values)
                }
                FastRow::Scalars(_) => {
                    let values = extract_row(block, row_idx)?;
                    let bytes = size_of::<FastEntry>() as u64 + row_mem_bytes(&values);
                    evicted.row = FastRow::Heap(values);
                    bytes
                }
            }
        };
        if new_bytes > old_bytes {
            held.grow(new_bytes - old_bytes)?;
        } else {
            held.shrink(old_bytes - new_bytes);
        }
        evicted.k0 = k0;
        evicted.k1 = k1;
        evicted.seq = seq;
        evicted.bytes = new_bytes;
        self.heap.push(evicted);
        self.worst_k0 = self.heap.peek().expect("full heap").k0;
        Ok(true)
    }

    fn push(&mut self, entry: FastEntry, limit: usize, held: &mut Reservation) -> Result<()> {
        if self.heap.len() < limit {
            held.grow(entry.bytes)?;
            self.heap.push(entry);
            if self.heap.len() == limit {
                self.worst_k0 = self.heap.peek().expect("full heap").k0;
            }
            return Ok(());
        }
        if let Some(top) = self.heap.peek()
            && entry < *top
        {
            let evicted = self.heap.pop().expect("full heap");
            if entry.bytes > evicted.bytes {
                held.grow(entry.bytes - evicted.bytes)?;
            } else {
                held.shrink(evicted.bytes - entry.bytes);
            }
            self.heap.push(entry);
            self.worst_k0 = self.heap.peek().expect("full heap").k0;
        }
        Ok(())
    }
}

#[inline]
fn past_u64_cutoff(key: u64, cut: u64, desc: bool) -> bool {
    if desc { key < cut } else { key > cut }
}

/**
 * Cross-worker partition cutoff tracker for `ORDER BY unsigned_partition, row_number() LIMIT N`.
 *
 * Each worker checks the atomic `cutoff` with zero locks per row and merges per-block
 * partition counts once per block so workers collectively prune partitions past the global
 * `LIMIT` as soon as earlier partitions accumulate enough rows across all threads.
 */
struct SharedPartitionCutoff {
    desc: bool,
    per_partition: usize,
    total_limit: usize,
    has_cutoff: AtomicBool,
    cutoff: AtomicU64,
    counts: Mutex<BTreeMap<u64, usize>>,
}

impl SharedPartitionCutoff {
    fn new(desc: bool, per_partition: usize, total_limit: usize) -> Self {
        Self {
            desc,
            per_partition,
            total_limit,
            has_cutoff: AtomicBool::new(false),
            cutoff: AtomicU64::new(if desc { 0 } else { u64::MAX }),
            counts: Mutex::new(BTreeMap::new()),
        }
    }

    #[inline]
    fn current(&self) -> Option<u64> {
        self.has_cutoff
            .load(AtomicOrder::Acquire)
            .then(|| self.cutoff.load(AtomicOrder::Relaxed))
    }

    fn record_block(&self, delta: &hashbrown::HashMap<u64, usize>) -> Option<u64> {
        let mut map = self.counts.lock().unwrap_or_else(|e| e.into_inner());
        let existing = self.current();
        for (&p, &cnt) in delta {
            if let Some(cut) = existing
                && past_u64_cutoff(p, cut, self.desc)
            {
                continue;
            }
            let entry = map.entry(p).or_insert(0);
            *entry = entry.saturating_add(cnt).min(self.per_partition);
        }
        let mut acc = 0usize;
        let mut new_cut = None;
        if self.desc {
            for (&p, &cnt) in map.iter().rev() {
                acc = acc.saturating_add(cnt);
                if acc >= self.total_limit {
                    new_cut = Some(p);
                    break;
                }
            }
        } else {
            for (&p, &cnt) in map.iter() {
                acc = acc.saturating_add(cnt);
                if acc >= self.total_limit {
                    new_cut = Some(p);
                    break;
                }
            }
        }
        if let Some(cut) = new_cut {
            let tighter = existing.is_none_or(|old| if self.desc { cut > old } else { cut < old });
            if tighter {
                self.cutoff.store(cut, AtomicOrder::Relaxed);
                self.has_cutoff.store(true, AtomicOrder::Release);
                let desc = self.desc;
                map.retain(|&p, _| !past_u64_cutoff(p, cut, desc));
            }
            return Some(self.cutoff.load(AtomicOrder::Relaxed));
        }
        existing
    }
}

/** Per-worker state for the fast unsigned or interned-string partition + numeric order path. */
struct FastWorkerState {
    dense: Vec<Option<FastHeap>>,
    sparse: hashbrown::HashMap<u64, FastHeap>,
    /** Local string interning dictionary used only when partitioning by a binary string column. */
    short_labels: hashbrown::HashMap<u128, u64>,
    label_map: hashbrown::HashMap<Box<[u8]>, u64>,
    label_bytes: Vec<Box<[u8]>>,
    /**
     * Cached source-row -> label-id mapping for a small repeated string buffer (such as a
     * merged join build column gathered via `RowSelection::Indices`), avoiding per-row hashing.
     */
    string_buf_cache: Option<(Arc<ColumnBuffer>, Vec<u64>)>,
    /** Total rows seen per partition when `partition_limit` enables cutoff pruning. */
    cutoff: Option<u64>,
    /** Reusable per-block partition row counts reported to `SharedPartitionCutoff`. */
    block_counts: hashbrown::HashMap<u64, usize>,
    /** Surviving row indices in the current block when `cutoff` prunes rows before order encoding. */
    kept_rows: Vec<u32>,
    /** Surviving partition keys aligned with `kept_rows`. */
    kept_parts: Vec<u64>,
    /** Observed inline scalar layout (consistent across blocks for `FastRow::Scalars`). */
    scalar_layout: Option<ScalarLayout>,
    part_buf: Vec<u64>,
    k0_buf: Vec<u64>,
    k1_buf: Vec<u64>,
    held: Reservation,
}

impl FastWorkerState {
    fn new(memory: &MemoryTracker) -> Self {
        Self {
            dense: Vec::new(),
            sparse: hashbrown::HashMap::new(),
            short_labels: hashbrown::HashMap::new(),
            label_map: hashbrown::HashMap::new(),
            label_bytes: Vec::new(),
            string_buf_cache: None,
            cutoff: None,
            block_counts: hashbrown::HashMap::new(),
            kept_rows: Vec::new(),
            kept_parts: Vec::new(),
            scalar_layout: None,
            part_buf: Vec::new(),
            k0_buf: Vec::new(),
            k1_buf: Vec::new(),
            held: Reservation::batched(memory),
        }
    }

    #[inline]
    fn short_label_key(bytes: &[u8]) -> Option<u128> {
        if bytes.len() > 15 {
            return None;
        }
        let mut buf = [0u8; 16];
        buf[0] = bytes.len() as u8;
        buf[1..1 + bytes.len()].copy_from_slice(bytes);
        Some(u128::from_ne_bytes(buf))
    }

    fn intern_label(&mut self, bytes: &[u8]) -> Result<u64> {
        if let Some(sk) = Self::short_label_key(bytes) {
            if let Some(&id) = self.short_labels.get(&sk) {
                return Ok(id);
            }
            let id = self.label_bytes.len() as u64;
            self.held.grow((bytes.len() + 32) as u64)?;
            self.label_bytes.push(Box::from(bytes));
            self.short_labels.insert(sk, id);
            return Ok(id);
        }
        if let Some(&id) = self.label_map.get(bytes) {
            return Ok(id);
        }
        let id = self.label_bytes.len() as u64;
        self.held.grow((bytes.len() * 2 + 32) as u64)?;
        let boxed: Box<[u8]> = Box::from(bytes);
        self.label_bytes.push(boxed.clone());
        self.label_map.insert(boxed, id);
        Ok(id)
    }

    fn read_string_partition(&mut self, col: &Column) -> Result<()> {
        let n = col.len();
        self.part_buf.clear();
        self.part_buf.reserve(n);
        if let Column::Buffer { values, selection } = col
            && values.len() <= DENSE_PARTITION_LIMIT
            && let coordinator_columns::RowSelection::Indices(indices) = selection
        {
            let view = values.view();
            if let ColumnView::Strings { ends, bytes } = view.values {
                let hit = self
                    .string_buf_cache
                    .as_ref()
                    .is_some_and(|(buf, _)| Arc::ptr_eq(buf, values));
                if !hit {
                    let count = values.len();
                    let mut ids = Vec::with_capacity(count);
                    let mut start = 0usize;
                    if let Some(nulls) = view.nulls {
                        for (r, &is_null) in nulls.iter().enumerate().take(count) {
                            let end = ends.end(r);
                            if is_null != 0 {
                                ids.push(NULL_STRING_LABEL);
                            } else {
                                ids.push(self.intern_label(&bytes[start..end])?);
                            }
                            start = end;
                        }
                    } else {
                        for r in 0..count {
                            let end = ends.end(r);
                            ids.push(self.intern_label(&bytes[start..end])?);
                            start = end;
                        }
                    }
                    self.string_buf_cache = Some((Arc::clone(values), ids));
                }
                let (_, ids) = self.string_buf_cache.as_ref().expect("cache populated");
                for &src in indices.iter() {
                    self.part_buf.push(ids[src as usize]);
                }
                return Ok(());
            }
        }
        if !col.data_type().holds_null()
            && let Some(mapped) = col.map_string_cycles(|_, bytes| self.intern_label(bytes))?
        {
            self.part_buf.extend_from_slice(&mapped);
            return Ok(());
        }
        let read = col.string_reader();
        for row in 0..n {
            let id = match read(row) {
                Some(bytes) => self.intern_label(bytes)?,
                None => NULL_STRING_LABEL,
            };
            self.part_buf.push(id);
        }
        Ok(())
    }

    #[inline]
    fn heap_for<'a>(
        dense: &'a mut Vec<Option<FastHeap>>,
        sparse: &'a mut hashbrown::HashMap<u64, FastHeap>,
        key: u64,
    ) -> &'a mut FastHeap {
        if (key as usize) < DENSE_PARTITION_LIMIT {
            let idx = key as usize;
            if idx >= dense.len() {
                let new_len = (idx + 1).next_power_of_two().min(DENSE_PARTITION_LIMIT);
                dense.resize_with(new_len, || None);
            }
            dense[idx].get_or_insert_with(FastHeap::new)
        } else {
            sparse.entry(key).or_insert_with(FastHeap::new)
        }
    }

    /** Drop local partitions strictly past `cut` and shrink `held` immediately. */
    fn apply_cutoff(&mut self, desc: bool, cut: u64) {
        if let Some(old) = self.cutoff
            && (if desc { cut <= old } else { cut >= old })
        {
            return;
        }
        self.cutoff = Some(cut);
        for (idx, slot) in self.dense.iter_mut().enumerate() {
            let k = idx as u64;
            if past_u64_cutoff(k, cut, desc)
                && let Some(h) = slot.take()
            {
                let freed: u64 = h.heap.iter().map(|e| e.bytes).sum();
                self.held.shrink(freed);
            }
        }
        self.sparse.retain(|&k, h| {
            if past_u64_cutoff(k, cut, desc) {
                let freed: u64 = h.heap.iter().map(|e| e.bytes).sum();
                self.held.shrink(freed);
                false
            } else {
                true
            }
        });
        self.held.settle();
    }
}

/** One retained row in the generic top-K heap (any partition/order types or collations). */
struct GenericEntry {
    order_keys: Vec<BlockKey>,
    seq: u128,
    row: Vec<Option<Value>>,
    order_spec: Arc<[SortKey]>,
    bytes: u64,
}

impl Ord for GenericEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        compare_key_lists(&self.order_keys, &other.order_keys, &self.order_spec)
            .then_with(|| self.seq.cmp(&other.seq))
    }
}
impl PartialOrd for GenericEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for GenericEntry {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for GenericEntry {}

struct GenericWorkerState {
    heaps: hashbrown::HashMap<Vec<BlockKey>, BinaryHeap<GenericEntry>>,
    held: Reservation,
}

impl GenericWorkerState {
    fn new(memory: &MemoryTracker) -> Self {
        Self {
            heaps: hashbrown::HashMap::new(),
            held: Reservation::batched(memory),
        }
    }
}

impl BlockWindowTopNCursor<'_> {
    fn build(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        let wf = &self.w.functions[0];
        let string_part = wf.partition_by.len() == 1
            && wf
                .partition_types
                .first()
                .is_some_and(fast_string_partition_type)
            && wf
                .partition_collations
                .first()
                .is_some_and(|c| c.is_binary());
        let unsigned_part = wf.partition_by.len() <= 1
            && wf
                .partition_types
                .first()
                .is_none_or(fast_unsigned_partition_type)
            && wf
                .partition_collations
                .first()
                .is_none_or(|c| c.is_binary());
        let use_fast = (unsigned_part || string_part)
            && wf.order_by.len() <= 2
            && wf.order_by.iter().all(|k| fast_numeric_type(&k.ty));

        let mut held = Reservation::new(rt.memory());
        let result = if use_fast {
            self.build_fast(wf, string_part, rt, &mut held)
        } else {
            self.build_generic(wf, rt, &mut held)
        };
        self.held = Some(held);
        result
    }

    fn build_fast(
        &self,
        wf: &WindowFunc,
        string_part: bool,
        rt: &mut Runtime,
        held: &mut Reservation,
    ) -> Result<Option<Block>> {
        let limit = self.config.per_partition;
        let partition_limit = self.config.partition_limit;
        let part_expr = wf.partition_by.first().cloned();
        let part_ty = wf.partition_types.first().cloned();
        let order0 = wf.order_by.first().cloned();
        let order1 = wf.order_by.get(1).cloned();
        let input_schema = Arc::clone(&self.input_schema);
        let shared_cutoff = if !string_part {
            partition_limit.map(|(desc, _, total_limit)| {
                Arc::new(SharedPartitionCutoff::new(desc, limit, total_limit))
            })
        } else {
            None
        };
        let shared_cutoff_w = shared_cutoff.clone();

        let step_fast = move |state: &mut FastWorkerState,
                              block: Block,
                              base: u128,
                              ctx: &mut dyn EvalContext|
              -> Result<()> {
            let n = block.rows();
            if n == 0 {
                return Ok(());
            }
            if let Some(shared) = &shared_cutoff_w
                && let Some(cut) = shared.current()
            {
                state.apply_cutoff(shared.desc, cut);
            }
            if let (Some(expr), Some(ty)) = (&part_expr, &part_ty) {
                let col = eval_block(expr, ty, &block, ctx)?;
                if string_part {
                    state.read_string_partition(&col)?;
                } else {
                    read_unsigned_column(&col, &mut state.part_buf)?;
                }
            } else {
                state.part_buf.clear();
                state.part_buf.resize(n, 0);
            }
            // Pre-block cutoff discovery and pruning: compute/tighten the global partition
            // cutoff from `part_buf` BEFORE touching `k0`, `k1`, or allocating per-partition
            // heaps, then evaluate order keys only on surviving rows when selective.
            let mut use_filtered_block = false;
            if !string_part && let Some(shared) = &shared_cutoff_w {
                let desc = shared.desc;
                let total_limit = shared.total_limit;
                state.block_counts.clear();
                state.kept_rows.clear();
                state.kept_parts.clear();
                if let Some(cut) = state.cutoff {
                    for (row, &p) in state.part_buf.iter().enumerate() {
                        if !past_u64_cutoff(p, cut, desc) {
                            state.kept_rows.push(row as u32);
                            state.kept_parts.push(p);
                            *state.block_counts.entry(p).or_insert(0) += 1;
                        }
                    }
                    if state.kept_rows.is_empty() {
                        return Ok(());
                    }
                    if let Some(new_cut) = shared.record_block(&state.block_counts) {
                        state.apply_cutoff(desc, new_cut);
                        if new_cut != cut {
                            let mut write = 0usize;
                            for i in 0..state.kept_rows.len() {
                                let p = state.kept_parts[i];
                                if !past_u64_cutoff(p, new_cut, desc) {
                                    state.kept_rows[write] = state.kept_rows[i];
                                    state.kept_parts[write] = p;
                                    write += 1;
                                }
                            }
                            state.kept_rows.truncate(write);
                            state.kept_parts.truncate(write);
                            if state.kept_rows.is_empty() {
                                return Ok(());
                            }
                        }
                    }
                    use_filtered_block = state.kept_rows.len().saturating_mul(2) < n;
                } else {
                    for &p in &state.part_buf {
                        *state.block_counts.entry(p).or_insert(0) += 1;
                    }
                    // When this block alone covers more than `total_limit` partitions, find the
                    // exact local cutoff before touching the shared mutex so `SharedPartitionCutoff`
                    // only receives <= `total_limit` candidate partitions instead of all keys.
                    if state.block_counts.len() > total_limit {
                        let mut pairs: Vec<(u64, usize)> = state
                            .block_counts
                            .iter()
                            .map(|(&p, &c)| (p, c.min(limit)))
                            .collect();
                        pairs.sort_unstable_by(
                            |a, b| {
                                if desc { b.0.cmp(&a.0) } else { a.0.cmp(&b.0) }
                            },
                        );
                        let mut acc = 0usize;
                        let mut local_cut = None;
                        for (p, c) in pairs {
                            acc = acc.saturating_add(c);
                            if acc >= total_limit {
                                local_cut = Some(p);
                                break;
                            }
                        }
                        if let Some(lcut) = local_cut {
                            state
                                .block_counts
                                .retain(|&p, _| !past_u64_cutoff(p, lcut, desc));
                        }
                    }
                    if let Some(new_cut) = shared.record_block(&state.block_counts) {
                        state.apply_cutoff(desc, new_cut);
                        for (row, &p) in state.part_buf.iter().enumerate() {
                            if !past_u64_cutoff(p, new_cut, desc) {
                                state.kept_rows.push(row as u32);
                                state.kept_parts.push(p);
                            }
                        }
                        if state.kept_rows.is_empty() {
                            return Ok(());
                        }
                        use_filtered_block = state.kept_rows.len().saturating_mul(2) < n;
                    }
                }
            }
            let work_block = if use_filtered_block {
                block.selected(coordinator_columns::RowSelection::indices(
                    state.kept_rows.clone(),
                ))?
            } else {
                block
            };
            let work_rows = work_block.rows();
            if let Some(k0) = &order0 {
                let col = eval_block(&k0.expr, &k0.ty, &work_block, ctx)?;
                encode_numeric_column(&col, k0, &mut state.k0_buf)?;
            } else {
                state.k0_buf.clear();
                state.k0_buf.resize(work_rows, 0);
            }
            if let Some(k1) = &order1 {
                let col = eval_block(&k1.expr, &k1.ty, &work_block, ctx)?;
                encode_numeric_column(&col, k1, &mut state.k1_buf)?;
            } else {
                state.k1_buf.clear();
                state.k1_buf.resize(work_rows, 0);
            }
            let block_layout = ScalarLayout::from_block(&work_block, &input_schema);
            let layout = match (state.scalar_layout, block_layout) {
                (None, Some(l)) => {
                    state.scalar_layout = Some(l);
                    Some(l)
                }
                (Some(prev), Some(curr)) if prev == curr => Some(prev),
                _ => None,
            };
            if use_filtered_block {
                for i in 0..work_rows {
                    let p = state.kept_parts[i];
                    let k0 = state.k0_buf[i];
                    let k1 = state.k1_buf[i];
                    let seq = base + (state.kept_rows[i] as u128);
                    let heap = FastWorkerState::heap_for(&mut state.dense, &mut state.sparse, p);
                    heap.push_from_block(
                        k0,
                        k1,
                        seq,
                        &work_block,
                        i,
                        layout.as_ref(),
                        limit,
                        &mut state.held,
                    )?;
                }
            } else {
                for row in 0..work_rows {
                    let p = state.part_buf[row];
                    if !string_part
                        && let (Some((desc, _, _)), Some(cut)) = (partition_limit, state.cutoff)
                        && past_u64_cutoff(p, cut, desc)
                    {
                        continue;
                    }
                    let k0 = state.k0_buf[row];
                    let k1 = state.k1_buf[row];
                    let seq = base + (row as u128);
                    let heap = FastWorkerState::heap_for(&mut state.dense, &mut state.sparse, p);
                    heap.push_from_block(
                        k0,
                        k1,
                        seq,
                        &work_block,
                        row,
                        layout.as_ref(),
                        limit,
                        &mut state.held,
                    )?;
                }
            }
            Ok(())
        };

        let worker_mem = rt.memory().clone();
        let step_par = step_fast.clone();
        let states = if let Some(states) = run_scan_workers(
            &self.w.input,
            self.env,
            rt,
            {
                let worker_mem = worker_mem.clone();
                move || Ok(FastWorkerState::new(&worker_mem))
            },
            {
                let step_par = step_par.clone();
                move |state, block, base, ctx| {
                    TableFunctionContext::check_deadline(ctx)?;
                    step_par(state, block, base, ctx)
                }
            },
        )? {
            states
        } else if let Some(states) = super::super::join::run_join_workers(
            &self.w.input,
            self.config.required.as_deref(),
            self.env,
            rt,
            move || Ok(FastWorkerState::new(&worker_mem)),
            move |state, block, base, ctx| {
                TableFunctionContext::check_deadline(ctx)?;
                step_par(state, block, base, ctx)
            },
        )? {
            states
        } else {
            let Some(mut cursor) = super::super::block::build(&self.w.input, self.env, &[])? else {
                return Err(Error::internal("window top-n input lost block cursor"));
            };
            let mut state = FastWorkerState::new(rt.memory());
            let mut block_idx = 0u64;
            while let Some(block) = cursor.next_block(rt)? {
                rt.check_deadline()?;
                let base = (block_idx as u128) << 48;
                block_idx += 1;
                let mut ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: &[],
                };
                step_fast(&mut state, block, base, &mut ctx)?;
            }
            vec![state]
        };

        let scalar_layout = states.iter().find_map(|s| s.scalar_layout);
        let normalize_entry = |mut entry: FastEntry, worker_layout: Option<ScalarLayout>| {
            if worker_layout != scalar_layout
                && let FastRow::Scalars(bits) = entry.row
                && let Some(layout) = worker_layout
            {
                let mut out = vec![None; self.input_schema.len()];
                for (&c, &word) in layout.cols[..layout.len].iter().zip(&bits[..layout.len]) {
                    out[c] = Some(decode_scalar_value(&self.input_schema.types()[c], word));
                }
                entry.bytes = size_of::<FastEntry>() as u64 + row_mem_bytes(&out);
                entry.row = FastRow::Heap(out);
            }
            entry
        };

        if string_part {
            let mut merged: hashbrown::HashMap<Option<Box<[u8]>>, FastHeap> =
                hashbrown::HashMap::new();
            for mut worker in states {
                rt.check_deadline()?;
                let worker_layout = worker.scalar_layout;
                let labels = worker.label_bytes;
                for (idx, slot) in worker.dense.into_iter().enumerate() {
                    if let Some(h) = slot {
                        let key = Some(labels[idx].clone());
                        let target = merged.entry(key).or_insert_with(FastHeap::new);
                        for entry in h.heap {
                            worker.held.shrink(entry.bytes);
                            let entry = normalize_entry(entry, worker_layout);
                            target.push(entry, limit, held)?;
                        }
                    }
                }
                for (k, h) in worker.sparse {
                    let key = if k == NULL_STRING_LABEL {
                        None
                    } else {
                        Some(labels[k as usize].clone())
                    };
                    let target = merged.entry(key).or_insert_with(FastHeap::new);
                    for entry in h.heap {
                        worker.held.shrink(entry.bytes);
                        let entry = normalize_entry(entry, worker_layout);
                        target.push(entry, limit, held)?;
                    }
                }
                worker.held.settle();
            }
            if merged.is_empty() {
                return Ok(None);
            }
            let mut groups: Vec<_> = merged
                .into_iter()
                .map(|(k, h)| {
                    let mut items = h.heap.into_vec();
                    items.sort_unstable();
                    (k, items)
                })
                .collect();
            if let Some((desc, null_order, _)) = partition_limit {
                let null_left = match null_order {
                    NullOrder::Greatest => Ordering::Greater,
                    NullOrder::Least => Ordering::Less,
                };
                groups.sort_unstable_by(|a, b| {
                    let cmp = match (&a.0, &b.0) {
                        (Some(x), Some(y)) => x.cmp(y),
                        (None, None) => Ordering::Equal,
                        (Some(_), None) => null_left.reverse(),
                        (None, Some(_)) => null_left,
                    };
                    if desc { cmp.reverse() } else { cmp }
                });
            }
            let max_total = partition_limit.map_or(usize::MAX, |(_, _, n)| n);
            let mut rows_out: Vec<FastRow> = Vec::new();
            let mut ranks_out: Vec<u64> = Vec::new();
            for (_, items) in groups {
                rt.check_deadline()?;
                for (pos, item) in items.into_iter().enumerate() {
                    if rows_out.len() >= max_total {
                        break;
                    }
                    rows_out.push(item.row);
                    ranks_out.push((pos + 1) as u64);
                }
                if rows_out.len() >= max_total {
                    break;
                }
            }
            return self.materialize_fast_block(rows_out, ranks_out, scalar_layout, held);
        }

        // Merge all worker heaps per partition into final sorted top-K groups,
        // skipping partitions past the final global cutoff and shrinking worker reservations
        // before growing the merge reservation so peak memory never doubles.
        let final_cut = shared_cutoff.as_ref().and_then(|s| s.current());
        let cut_desc = partition_limit.is_some_and(|(desc, _, _)| desc);
        let mut merged: hashbrown::HashMap<u64, FastHeap> = hashbrown::HashMap::new();
        for mut worker in states {
            rt.check_deadline()?;
            let worker_layout = worker.scalar_layout;
            for (idx, slot) in worker.dense.into_iter().enumerate() {
                if let Some(h) = slot {
                    let k = idx as u64;
                    if let Some(cut) = final_cut
                        && past_u64_cutoff(k, cut, cut_desc)
                    {
                        let freed: u64 = h.heap.iter().map(|e| e.bytes).sum();
                        worker.held.shrink(freed);
                        continue;
                    }
                    let target = merged.entry(k).or_insert_with(FastHeap::new);
                    for entry in h.heap {
                        worker.held.shrink(entry.bytes);
                        let entry = normalize_entry(entry, worker_layout);
                        target.push(entry, limit, held)?;
                    }
                }
            }
            for (k, h) in worker.sparse {
                if let Some(cut) = final_cut
                    && past_u64_cutoff(k, cut, cut_desc)
                {
                    let freed: u64 = h.heap.iter().map(|e| e.bytes).sum();
                    worker.held.shrink(freed);
                    continue;
                }
                let target = merged.entry(k).or_insert_with(FastHeap::new);
                for entry in h.heap {
                    worker.held.shrink(entry.bytes);
                    let entry = normalize_entry(entry, worker_layout);
                    target.push(entry, limit, held)?;
                }
            }
            worker.held.settle();
        }
        if merged.is_empty() {
            return Ok(None);
        }

        let mut groups: Vec<(u64, Vec<FastEntry>)> = merged
            .into_iter()
            .map(|(k, h)| {
                let mut items = h.heap.into_vec();
                items.sort_unstable();
                (k, items)
            })
            .collect();
        if let Some((desc, _, _)) = partition_limit {
            groups.sort_unstable_by(|a, b| if desc { b.0.cmp(&a.0) } else { a.0.cmp(&b.0) });
        }

        let max_total = partition_limit.map_or(usize::MAX, |(_, _, n)| n);
        let mut rows_out: Vec<FastRow> = Vec::new();
        let mut ranks_out: Vec<u64> = Vec::new();
        for (_, items) in groups {
            rt.check_deadline()?;
            for (pos, item) in items.into_iter().enumerate() {
                if rows_out.len() >= max_total {
                    break;
                }
                rows_out.push(item.row);
                ranks_out.push((pos + 1) as u64);
            }
            if rows_out.len() >= max_total {
                break;
            }
        }
        self.materialize_fast_block(rows_out, ranks_out, scalar_layout, held)
    }

    fn build_generic(
        &self,
        wf: &WindowFunc,
        rt: &mut Runtime,
        held: &mut Reservation,
    ) -> Result<Option<Block>> {
        let limit = self.config.per_partition;
        let partition_limit = self.config.partition_limit;
        let part_exprs = wf.partition_by.clone();
        let part_types = wf.partition_types.clone();
        let part_collations = wf.partition_collations.clone();
        let order_spec: Arc<[SortKey]> = Arc::from(wf.order_by.as_slice());

        let step_generic = move |state: &mut GenericWorkerState,
                                 block: Block,
                                 base: u128,
                                 ctx: &mut dyn EvalContext|
              -> Result<()> {
            let n = block.rows();
            if n == 0 {
                return Ok(());
            }
            let part_cols: Vec<Column> = part_exprs
                .iter()
                .zip(&part_types)
                .map(|(e, ty)| eval_block(e, ty, &block, ctx))
                .collect::<Result<Vec<_>>>()?;
            let order_cols: Vec<Column> = order_spec
                .iter()
                .map(|k| eval_block(&k.expr, &k.ty, &block, ctx))
                .collect::<Result<Vec<_>>>()?;
            let mut key_buf = Vec::with_capacity(part_cols.len());
            let mut ord_buf = Vec::with_capacity(order_cols.len());
            for row in 0..n {
                key_buf.clear();
                for (col, &coll) in part_cols.iter().zip(&part_collations) {
                    key_buf.push(column_key(col, row, coll));
                }
                ord_buf.clear();
                for (col, key) in order_cols.iter().zip(order_spec.iter()) {
                    ord_buf.push(column_key(col, row, key.collation));
                }
                let seq = base + (row as u128);
                let accept = match state.heaps.get(&key_buf) {
                    None => true,
                    Some(heap) if heap.len() < limit => true,
                    Some(heap) => {
                        let top = heap.peek().expect("full heap");
                        compare_key_lists(&ord_buf, &top.order_keys, &order_spec)
                            .then_with(|| seq.cmp(&top.seq))
                            .is_lt()
                    }
                };
                if !accept {
                    continue;
                }
                let values = extract_row(&block, row)?;
                let order_keys = ord_buf.clone();
                let bytes = size_of::<GenericEntry>() as u64
                    + order_keys.iter().map(BlockKey::bytes).sum::<u64>()
                    + row_mem_bytes(&values);
                let entry = GenericEntry {
                    order_keys,
                    seq,
                    row: values,
                    order_spec: Arc::clone(&order_spec),
                    bytes,
                };
                let heap = match state.heaps.get_mut(&key_buf) {
                    Some(h) => h,
                    None => {
                        let key_bytes: u64 = key_buf.iter().map(BlockKey::bytes).sum();
                        state.held.grow(key_bytes)?;
                        state.heaps.entry(key_buf.clone()).or_default()
                    }
                };
                if heap.len() < limit {
                    state.held.grow(entry.bytes)?;
                    heap.push(entry);
                } else if let Some(top) = heap.peek()
                    && entry < *top
                {
                    let evicted = heap.pop().expect("full heap");
                    if entry.bytes > evicted.bytes {
                        state.held.grow(entry.bytes - evicted.bytes)?;
                    } else {
                        state.held.shrink(evicted.bytes - entry.bytes);
                    }
                    heap.push(entry);
                }
            }
            Ok(())
        };

        let worker_mem = rt.memory().clone();
        let step_par = step_generic.clone();
        let states = if let Some(states) = run_scan_workers(
            &self.w.input,
            self.env,
            rt,
            {
                let worker_mem = worker_mem.clone();
                move || Ok(GenericWorkerState::new(&worker_mem))
            },
            {
                let step_par = step_par.clone();
                move |state, block, base, ctx| {
                    TableFunctionContext::check_deadline(ctx)?;
                    step_par(state, block, base, ctx)
                }
            },
        )? {
            states
        } else if let Some(states) = super::super::join::run_join_workers(
            &self.w.input,
            self.config.required.as_deref(),
            self.env,
            rt,
            move || Ok(GenericWorkerState::new(&worker_mem)),
            move |state, block, base, ctx| {
                TableFunctionContext::check_deadline(ctx)?;
                step_par(state, block, base, ctx)
            },
        )? {
            states
        } else {
            let Some(mut cursor) = super::super::block::build(&self.w.input, self.env, &[])? else {
                return Err(Error::internal("window top-n input lost block cursor"));
            };
            let mut state = GenericWorkerState::new(rt.memory());
            let mut block_idx = 0u64;
            while let Some(block) = cursor.next_block(rt)? {
                rt.check_deadline()?;
                let base = (block_idx as u128) << 48;
                block_idx += 1;
                let mut ctx = EvalCtx {
                    rt,
                    env: self.env,
                    outer: &[],
                };
                step_generic(&mut state, block, base, &mut ctx)?;
            }
            vec![state]
        };

        let mut merged: hashbrown::HashMap<Vec<BlockKey>, BinaryHeap<GenericEntry>> =
            hashbrown::HashMap::new();
        for mut worker in states {
            rt.check_deadline()?;
            for (k, h) in worker.heaps {
                let target = merged.entry(k).or_default();
                for entry in h {
                    worker.held.shrink(entry.bytes);
                    if target.len() < limit {
                        held.grow(entry.bytes)?;
                        target.push(entry);
                    } else if let Some(top) = target.peek()
                        && entry < *top
                    {
                        let evicted = target.pop().expect("full heap");
                        if entry.bytes > evicted.bytes {
                            held.grow(entry.bytes - evicted.bytes)?;
                        } else {
                            held.shrink(evicted.bytes - entry.bytes);
                        }
                        target.push(entry);
                    }
                }
            }
            worker.held.settle();
        }
        if merged.is_empty() {
            return Ok(None);
        }

        let mut groups: Vec<(Vec<BlockKey>, Vec<GenericEntry>)> = merged
            .into_iter()
            .map(|(k, h)| {
                let mut items = h.into_vec();
                items.sort_unstable();
                (k, items)
            })
            .collect();
        if let Some((desc, null_order, _)) = partition_limit {
            let p_ty = &wf.partition_types[0];
            let p_coll = wf.partition_collations[0];
            groups.sort_unstable_by(|a, b| {
                let cmp = a.0[0].compare(&b.0[0], p_ty, null_order, p_coll);
                if desc { cmp.reverse() } else { cmp }
            });
        }

        let max_total = partition_limit.map_or(usize::MAX, |(_, _, n)| n);
        let mut rows_out = Vec::new();
        let mut ranks_out = Vec::new();
        for (_, items) in groups {
            rt.check_deadline()?;
            for (pos, item) in items.into_iter().enumerate() {
                if rows_out.len() >= max_total {
                    break;
                }
                rows_out.push(item.row);
                ranks_out.push((pos + 1) as u64);
            }
            if rows_out.len() >= max_total {
                break;
            }
        }
        self.materialize_block(rows_out, ranks_out, held)
    }

    fn materialize_fast_block(
        &self,
        rows: Vec<FastRow>,
        ranks: Vec<u64>,
        scalar_layout: Option<ScalarLayout>,
        held: &mut Reservation,
    ) -> Result<Option<Block>> {
        let count = rows.len();
        if count == 0 {
            return Ok(None);
        }
        if let Some(layout) = scalar_layout
            && rows.iter().all(|r| matches!(r, FastRow::Scalars(_)))
        {
            let in_cols = self.input_schema.len();
            let mut columns: Vec<Option<Column>> = vec![None; in_cols];
            for slot in 0..layout.len {
                let c = layout.cols[slot];
                let ty = &self.input_schema.types()[c];
                let mut buf = ColumnBuffer::new(ty);
                buf.reserve(count);
                for row in &rows {
                    let FastRow::Scalars(bits) = row else {
                        unreachable!("all rows verified inline scalars");
                    };
                    buf.push(decode_scalar_value(ty, bits[slot]))?;
                }
                held.grow(buf.allocated_bytes())?;
                columns[c] = Some(Column::new(Arc::new(buf)));
            }
            let mut rank_buf = ColumnBuffer::new(&DataType::UInt64);
            rank_buf.reserve(count);
            for rank in ranks {
                rank_buf.push_u64(rank)?;
            }
            held.grow(rank_buf.allocated_bytes())?;
            columns.push(Some(Column::new(Arc::new(rank_buf))));
            return Block::new(Arc::clone(&self.output_schema), columns, count).map(Some);
        }
        let in_cols = self.input_schema.len();
        let expanded: Vec<Vec<Option<Value>>> = rows
            .into_iter()
            .map(|row| match row {
                FastRow::Heap(v) => v,
                FastRow::Scalars(bits) => {
                    let layout = scalar_layout.expect("scalar row requires scalar layout");
                    let mut out = vec![None; in_cols];
                    for (&c, &word) in layout.cols[..layout.len].iter().zip(&bits[..layout.len]) {
                        out[c] = Some(decode_scalar_value(&self.input_schema.types()[c], word));
                    }
                    out
                }
            })
            .collect();
        self.materialize_block(expanded, ranks, held)
    }

    fn materialize_block(
        &self,
        rows: Vec<Vec<Option<Value>>>,
        ranks: Vec<u64>,
        held: &mut Reservation,
    ) -> Result<Option<Block>> {
        let count = rows.len();
        if count == 0 {
            return Ok(None);
        }
        let in_cols = self.input_schema.len();
        let mut columns: Vec<Option<Column>> = Vec::with_capacity(in_cols + 1);
        for c in 0..in_cols {
            let present = rows[0][c].is_some();
            if !present {
                columns.push(None);
                continue;
            }
            let mut buf = ColumnBuffer::new(&self.input_schema.types()[c]);
            buf.reserve(count);
            for row in &rows {
                buf.push(
                    row[c]
                        .clone()
                        .ok_or_else(|| Error::internal("inconsistent column presence in top-n"))?,
                )?;
            }
            held.grow(buf.allocated_bytes())?;
            columns.push(Some(Column::new(Arc::new(buf))));
        }
        let mut rank_buf = ColumnBuffer::new(&DataType::UInt64);
        rank_buf.reserve(count);
        for rank in ranks {
            rank_buf.push_u64(rank)?;
        }
        held.grow(rank_buf.allocated_bytes())?;
        columns.push(Some(Column::new(Arc::new(rank_buf))));
        Block::new(Arc::clone(&self.output_schema), columns, count).map(Some)
    }
}

/** One block plus either a uniform `(morsel, block)` base or per-row scan sequences after compaction. */
enum BlockSeqs {
    Base(u128),
    Explicit(Vec<u128>),
}

impl BlockSeqs {
    #[inline]
    fn get(&self, row: usize) -> u128 {
        match self {
            Self::Base(base) => *base + (row as u128),
            Self::Explicit(seqs) => seqs[row],
        }
    }

    fn bytes(&self) -> u64 {
        match self {
            Self::Base(_) => 0,
            Self::Explicit(v) => (v.len() * size_of::<u128>()) as u64,
        }
    }
}

/** Per-partition columnar buffer for streaming `OrderedWindow` compaction. */
struct PartitionBlocks {
    blocks: Vec<(Block, BlockSeqs)>,
    rows: usize,
    bytes: u64,
}

impl PartitionBlocks {
    fn new() -> Self {
        Self {
            blocks: Vec::new(),
            rows: 0,
            bytes: 0,
        }
    }

    fn push(&mut self, block: Block, seqs: BlockSeqs, held: &mut Reservation) -> Result<()> {
        let rows = block.rows();
        let bytes = block.allocated_bytes() + seqs.bytes();
        held.grow(bytes)?;
        self.rows += rows;
        self.bytes += bytes;
        self.blocks.push((block, seqs));
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn compact(
        &mut self,
        schema: &Arc<BlockSchema>,
        order0: Option<&SortKey>,
        order1: Option<&SortKey>,
        needed: usize,
        k0_buf: &mut Vec<u64>,
        k1_buf: &mut Vec<u64>,
        held: &mut Reservation,
    ) -> Result<()> {
        if self.rows <= needed || self.blocks.is_empty() {
            return Ok(());
        }
        let entries = std::mem::take(&mut self.blocks);
        let mut raw_blocks = Vec::with_capacity(entries.len());
        let mut all_seqs = Vec::with_capacity(self.rows);
        for (b, s) in entries {
            for r in 0..b.rows() {
                all_seqs.push(s.get(r));
            }
            raw_blocks.push(b);
        }
        let merged = super::super::block::concatenate_blocks(raw_blocks, Arc::clone(schema))?;
        let n = merged.rows();
        if n <= needed {
            let seqs = BlockSeqs::Explicit(all_seqs);
            let new_bytes = merged.allocated_bytes() + seqs.bytes();
            if new_bytes > self.bytes {
                held.grow(new_bytes - self.bytes)?;
            } else {
                held.shrink(self.bytes - new_bytes);
            }
            self.bytes = new_bytes;
            self.rows = n;
            self.blocks.push((merged, seqs));
            return Ok(());
        }
        if let Some(k0) = order0 {
            let EvalExpr::Column(i) = k0.expr else {
                return Err(Error::internal("ordered window expects direct column key"));
            };
            encode_numeric_column(merged.column(i)?, k0, k0_buf)?;
        } else {
            k0_buf.clear();
            k0_buf.resize(n, 0);
        }
        if let Some(k1) = order1 {
            let EvalExpr::Column(i) = k1.expr else {
                return Err(Error::internal("ordered window expects direct column key"));
            };
            encode_numeric_column(merged.column(i)?, k1, k1_buf)?;
        } else {
            k1_buf.clear();
            k1_buf.resize(n, 0);
        }
        let mut indices: Vec<u32> = (0..n as u32).collect();
        let cmp = |a: &u32, b: &u32| {
            let ia = *a as usize;
            let ib = *b as usize;
            k0_buf[ia]
                .cmp(&k0_buf[ib])
                .then_with(|| k1_buf[ia].cmp(&k1_buf[ib]))
                .then_with(|| all_seqs[ia].cmp(&all_seqs[ib]))
        };
        indices.select_nth_unstable_by(needed, cmp);
        indices.truncate(needed);
        let kept_seqs: Vec<u128> = indices.iter().map(|&i| all_seqs[i as usize]).collect();
        let selected = merged.selected(coordinator_columns::RowSelection::indices(indices))?;
        let compacted =
            super::super::block::concatenate_blocks(vec![selected], Arc::clone(schema))?;
        let seqs = BlockSeqs::Explicit(kept_seqs);
        let new_bytes = compacted.allocated_bytes() + seqs.bytes();
        if new_bytes > self.bytes {
            held.grow(new_bytes - self.bytes)?;
        } else {
            held.shrink(self.bytes - new_bytes);
        }
        self.bytes = new_bytes;
        self.rows = compacted.rows();
        self.blocks.push((compacted, seqs));
        Ok(())
    }
}

/** Per-worker columnar streaming state for `OrderedWindow` (zero per-row Value allocations). */
struct OrderedStringWorkerState {
    parts: hashbrown::HashMap<Box<[u8]>, PartitionBlocks>,
    cutoff: Option<Box<[u8]>>,
    k0_buf: Vec<u64>,
    k1_buf: Vec<u64>,
    held: Reservation,
}

impl OrderedStringWorkerState {
    fn new(memory: &MemoryTracker) -> Self {
        Self {
            parts: hashbrown::HashMap::new(),
            cutoff: None,
            k0_buf: Vec::new(),
            k1_buf: Vec::new(),
            held: Reservation::batched(memory),
        }
    }

    fn update_cutoff(&mut self, desc: bool, total_limit: usize) {
        let mut keys: Vec<(&[u8], usize)> = self
            .parts
            .iter()
            .map(|(k, p)| (k.as_ref(), p.rows))
            .collect();
        keys.sort_unstable_by(|a, b| if desc { b.0.cmp(a.0) } else { a.0.cmp(b.0) });
        let mut acc = 0usize;
        let mut new_cut: Option<Box<[u8]>> = None;
        for (k, len) in keys {
            acc += len;
            if acc >= total_limit {
                new_cut = Some(Box::from(k));
                break;
            }
        }
        let Some(cut) = new_cut else {
            return;
        };
        if self.cutoff.as_deref() == Some(cut.as_ref()) {
            return;
        }
        self.cutoff = Some(cut.clone());
        self.parts.retain(|k, p| {
            let past = if desc {
                k.as_ref() < cut.as_ref()
            } else {
                k.as_ref() > cut.as_ref()
            };
            if past {
                self.held.shrink(p.bytes + k.len() as u64);
                false
            } else {
                true
            }
        });
    }
}

/**
 * Stream an `OrderedWindow` (`ORDER BY string_partition, numeric_order LIMIT N`) through
 * parallel per-worker columnar batch compaction without per-row Value allocation.
 *
 * Returns `Ok(None)` when the retention window exceeds `MAX_TOP_N_BOUND` or has more than
 * two order keys so the caller falls back to full materialization.
 */
pub(super) fn build_ordered_window_streaming(
    w: &Window,
    order: &super::OrderedWindow,
    env: Env<'_>,
    rt: &mut Runtime,
    held: &mut Reservation,
    input_schema: Arc<BlockSchema>,
) -> Result<Option<Option<Block>>> {
    let wf = &w.functions[0];
    let needed = order.retain.saturating_add(order.bounds.1.max(0) as usize);
    if order.retain == 0 || needed > MAX_TOP_N_BOUND || wf.order_by.len() > 2 {
        return Ok(None);
    }
    if !wf.order_by.iter().all(|k| fast_numeric_type(&k.ty)) {
        return Ok(None);
    }

    let part_col = order.partition;
    let desc = order.descending;
    let total_limit = order.retain;
    let compact_at = needed.saturating_mul(2).max(32_768);
    let order0 = wf.order_by.first().cloned();
    let order1 = wf.order_by.get(1).cloned();
    let order0_w = order0.clone();
    let order1_w = order1.clone();
    let schema_clone = Arc::clone(&input_schema);
    let memory = rt.memory().clone();

    let step_fn = move |state: &mut OrderedStringWorkerState,
                        block: Block,
                        base: u128,
                        _ctx: &mut dyn EvalContext|
          -> Result<()> {
        let n = block.rows();
        if n == 0 {
            return Ok(());
        }
        let partition = block.column(part_col)?;
        let part_reader = partition.string_reader();
        let mut groups: hashbrown::HashMap<&[u8], Vec<u32>> = hashbrown::HashMap::new();
        for row in 0..n {
            let key = part_reader(row).ok_or_else(|| {
                Error::internal("non-null string partition expected in ordered window")
            })?;
            if let Some(cut) = state.cutoff.as_deref()
                && (if desc { key < cut } else { key > cut })
            {
                continue;
            }
            groups.entry(key).or_default().push(row as u32);
        }
        if groups.is_empty() {
            return Ok(());
        }
        let mut local_held = std::mem::replace(&mut state.held, Reservation::batched(&memory));
        let mut inserted_any = false;
        let res = (|| -> Result<()> {
            for (key, indices) in groups {
                let (slice, seqs) = if indices.len() == n {
                    (block.clone(), BlockSeqs::Base(base))
                } else {
                    let seqs =
                        BlockSeqs::Explicit(indices.iter().map(|&i| base + (i as u128)).collect());
                    (
                        block.selected(coordinator_columns::RowSelection::indices(indices))?,
                        seqs,
                    )
                };
                if let Some(pbuf) = state.parts.get_mut(key) {
                    pbuf.push(slice, seqs, &mut local_held)?;
                    if pbuf.rows >= compact_at {
                        pbuf.compact(
                            &schema_clone,
                            order0_w.as_ref(),
                            order1_w.as_ref(),
                            needed,
                            &mut state.k0_buf,
                            &mut state.k1_buf,
                            &mut local_held,
                        )?;
                    }
                } else {
                    local_held.grow(key.len() as u64)?;
                    let mut pbuf = PartitionBlocks::new();
                    pbuf.push(slice, seqs, &mut local_held)?;
                    state.parts.insert(Box::from(key), pbuf);
                }
                inserted_any = true;
            }
            Ok(())
        })();
        state.held = local_held;
        res?;
        if inserted_any {
            state.update_cutoff(desc, total_limit);
        }
        Ok(())
    };

    let worker_mem = rt.memory().clone();
    let step_par = step_fn.clone();
    let states = if let Some(states) = run_scan_workers(
        &w.input,
        env,
        rt,
        move || Ok(OrderedStringWorkerState::new(&worker_mem)),
        move |state, block, base, ctx| {
            TableFunctionContext::check_deadline(ctx)?;
            step_par(state, block, base, ctx)
        },
    )? {
        states
    } else {
        // Sequential scans already feed OrderedWindow::output without extra copies when small.
        return Ok(None);
    };

    // Group winning partition blocks from all workers without materializing non-winning partitions,
    // transferring per-worker reservations into `held` so peak memory stays tracked.
    type MergedPartitionBlocks = (Vec<(Block, BlockSeqs)>, u64);
    let mut merged: hashbrown::HashMap<Box<[u8]>, MergedPartitionBlocks> =
        hashbrown::HashMap::new();
    for mut worker in states {
        rt.check_deadline()?;
        for (k, pbuf) in worker.parts {
            let part_bytes = pbuf.bytes;
            worker.held.shrink(part_bytes);
            held.grow(part_bytes)?;
            let entry = merged.entry(k).or_insert_with(|| (Vec::new(), 0));
            entry.0.extend(pbuf.blocks);
            entry.1 += part_bytes;
        }
        worker.held.settle();
    }
    if merged.is_empty() {
        return Ok(Some(None));
    }

    let mut part_keys: Vec<Box<[u8]>> = merged.keys().cloned().collect();
    part_keys.sort_unstable_by(|a, b| if desc { b.cmp(a) } else { a.cmp(b) });

    let mut output_types = input_schema.types().to_vec();
    let result_ty = match &wf.kind {
        WindowFuncKind::Aggregate(call) => call.bound.return_type.clone(),
        _ => return Ok(None),
    };
    let nullable = result_ty.holds_null();
    output_types.push(result_ty.clone());
    let output_schema = Arc::new(BlockSchema::new(output_types));

    let mut retained_blocks: Vec<Block> = Vec::new();
    let mut result_buf = ColumnBuffer::new(&result_ty);
    result_buf.reserve(order.retain);
    let mut total_emitted = 0usize;
    let mut k0_buf = Vec::new();
    let mut k1_buf = Vec::new();

    for key in part_keys {
        rt.check_deadline()?;
        let remaining = order.retain - total_emitted;
        if remaining == 0 {
            break;
        }
        let Some((entries, part_bytes)) = merged.remove(&key) else {
            continue;
        };
        let total_part_rows: usize = entries.iter().map(|(b, _)| b.rows()).sum();
        let mut raw_blocks = Vec::with_capacity(entries.len());
        let mut all_seqs = Vec::with_capacity(total_part_rows);
        for (b, s) in entries {
            for r in 0..b.rows() {
                all_seqs.push(s.get(r));
            }
            raw_blocks.push(b);
        }
        let part_block =
            super::super::block::concatenate_blocks(raw_blocks, Arc::clone(&input_schema))?;
        let n = part_block.rows();
        if n == 0 {
            continue;
        }
        let count = n.min(remaining);
        let part_needed = n.min(count.saturating_add(order.bounds.1.max(0) as usize));
        if let Some(k0) = &order0 {
            let EvalExpr::Column(i) = k0.expr else {
                return Err(Error::internal("ordered window expects direct column key"));
            };
            encode_numeric_column(part_block.column(i)?, k0, &mut k0_buf)?;
        } else {
            k0_buf.clear();
            k0_buf.resize(n, 0);
        }
        if let Some(k1) = &order1 {
            let EvalExpr::Column(i) = k1.expr else {
                return Err(Error::internal("ordered window expects direct column key"));
            };
            encode_numeric_column(part_block.column(i)?, k1, &mut k1_buf)?;
        } else {
            k1_buf.clear();
            k1_buf.resize(n, 0);
        }
        let mut rows: Vec<u32> = (0..n as u32).collect();
        let cmp = |a: &u32, b: &u32| {
            let ia = *a as usize;
            let ib = *b as usize;
            k0_buf[ia]
                .cmp(&k0_buf[ib])
                .then_with(|| k1_buf[ia].cmp(&k1_buf[ib]))
                .then_with(|| all_seqs[ia].cmp(&all_seqs[ib]))
        };
        if part_needed < n {
            rows.select_nth_unstable_by(part_needed, cmp);
            rows.truncate(part_needed);
        }
        rows.sort_unstable_by(cmp);

        let mean = part_block.column(order.argument)?;
        if order.running_sum {
            let mut sum = 0.0;
            for &row in &rows[..count] {
                sum += mean.as_f64(row as usize).expect("Float64 running sum");
                result_buf.push_f64(sum)?;
            }
        } else if let Some((buffer, selection)) = mean.buffer()
            && let ColumnView::Float64(values) = buffer.view().values
        {
            let view = buffer.view();
            for position in 0..count {
                result_buf.push(super::short_mean_value(
                    position,
                    rows.len(),
                    order.bounds,
                    nullable,
                    |i| {
                        let source = selection.source_row(rows[i] as usize);
                        (!view.is_null(source)).then(|| values[source])
                    },
                ))?;
            }
        } else {
            for position in 0..count {
                result_buf.push(super::short_mean_value(
                    position,
                    rows.len(),
                    order.bounds,
                    nullable,
                    |i| mean.as_f64(rows[i] as usize),
                ))?;
            }
        }
        rows.truncate(count);
        let selected = part_block.selected(coordinator_columns::RowSelection::indices(rows))?;
        drop(part_block);
        held.shrink(part_bytes);
        held.grow(selected.allocated_bytes())?;
        retained_blocks.push(selected);
        total_emitted += count;
    }
    for (_, (_, part_bytes)) in merged.drain() {
        held.shrink(part_bytes);
    }

    if total_emitted == 0 {
        return Ok(Some(None));
    }
    let input = super::super::block::concatenate_blocks(retained_blocks, input_schema)?;
    held.grow(result_buf.allocated_bytes())?;
    let mut columns = input.columns().to_vec();
    columns.push(Some(Column::new(Arc::new(result_buf))));
    Ok(Some(Some(input.project(output_schema, columns)?)))
}
