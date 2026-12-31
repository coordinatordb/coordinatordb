/*!
 * Shared bitmap utilities, expression pattern extractors, ASCII case-folding/substring
 * helpers, and type/value conversion guards for payload-index compilation and evaluation.
 */

use coordinator_expr::EvalExpr;
use coordinator_types::{ArithmeticOp, CompareSource, ComparisonOp, DataType, Dispatch, Value};
use roaring::{MultiOps, RoaringBitmap};

use super::{ColumnPayloadIndex, IndexKey};

pub(super) fn union_bitmaps(mut parts: Vec<RoaringBitmap>) -> RoaringBitmap {
    match parts.len() {
        0 => RoaringBitmap::new(),
        1 => parts.pop().unwrap_or_default(),
        _ => parts.iter().union(),
    }
}

pub(super) fn union_index_range(
    offsets: &[u32],
    blobs: &[u8],
    start: usize,
    end: usize,
) -> RoaringBitmap {
    if start >= end {
        return RoaringBitmap::new();
    }
    if end - start == 1 {
        return ColumnPayloadIndex::decode_blob(offsets, blobs, start);
    }
    let parts: Vec<RoaringBitmap> = (start..end)
        .map(|i| ColumnPayloadIndex::decode_blob(offsets, blobs, i))
        .collect();
    parts.iter().union()
}

/**
 * Complement-aware range union over an inverted index: when `[start, end)` covers more than
 * half of `total_keys`, subtracts the smaller excluded key set from `all_docs - nulls`
 * instead of decoding and unioning hundreds of included bitmaps.
 */
pub(super) fn union_index_range_smart(
    row_count: u32,
    nulls: &RoaringBitmap,
    offsets: &[u32],
    blobs: &[u8],
    total_keys: usize,
    start: usize,
    end: usize,
) -> RoaringBitmap {
    if start >= end {
        return RoaringBitmap::new();
    }
    let included = end - start;
    let excluded = total_keys.saturating_sub(included);
    if included > excluded && total_keys >= 4 {
        let mut out = all_docs(row_count);
        if !nulls.is_empty() {
            out -= nulls;
        }
        if excluded > 0 {
            let excl_parts: Vec<RoaringBitmap> = (0..start)
                .chain(end..total_keys)
                .map(|i| ColumnPayloadIndex::decode_blob(offsets, blobs, i))
                .collect();
            out -= excl_parts.iter().union();
        }
        return out;
    }
    union_index_range(offsets, blobs, start, end)
}

pub(super) fn all_docs(row_count: u32) -> RoaringBitmap {
    let mut bm = RoaringBitmap::new();
    if row_count > 0 {
        bm.insert_range(0..row_count);
    }
    bm
}

fn roaring_from_unsorted_docs(docs: &[u32]) -> RoaringBitmap {
    if docs.is_empty() {
        return RoaringBitmap::new();
    }
    let mut tmp = docs.to_vec();
    tmp.sort_unstable();
    RoaringBitmap::from_sorted_iter(tmp).unwrap_or_default()
}

pub(super) fn sorted_docs_range_smart(
    row_count: u32,
    nulls: &RoaringBitmap,
    docs: &[u32],
    start: usize,
    end: usize,
    restrict: Option<&RoaringBitmap>,
) -> RoaringBitmap {
    if start >= end {
        return RoaringBitmap::new();
    }
    let included = end - start;
    let excluded = docs.len().saturating_sub(included);
    if let Some(r) = restrict
        && (r.len() as usize) * 4 < included
    {
        let mut tmp = Vec::with_capacity((r.len() as usize).min(included));
        for &d in &docs[start..end] {
            if r.contains(d) {
                tmp.push(d);
            }
        }
        tmp.sort_unstable();
        return RoaringBitmap::from_sorted_iter(tmp).unwrap_or_default();
    }
    if included > excluded && docs.len() >= 64 {
        let mut out = all_docs(row_count);
        if !nulls.is_empty() {
            out -= nulls;
        }
        if excluded > 0 {
            let mut excl = Vec::with_capacity(excluded);
            excl.extend_from_slice(&docs[..start]);
            excl.extend_from_slice(&docs[end..]);
            excl.sort_unstable();
            if let Ok(excl_bm) = RoaringBitmap::from_sorted_iter(excl) {
                out -= excl_bm;
            }
        }
        return out;
    }
    roaring_from_unsorted_docs(&docs[start..end])
}

pub(super) fn extract_column(expr: &EvalExpr) -> Option<usize> {
    match expr {
        EvalExpr::Column(c) => Some(*c),
        _ => None,
    }
}

pub(super) fn extract_literal(expr: &EvalExpr) -> Option<&Value> {
    match expr {
        EvalExpr::Literal(v) => Some(v),
        _ => None,
    }
}

/** Match `lower(col)` (`false`) or `upper(col)` (`true`). */
pub(super) fn extract_case_folded_column(expr: &EvalExpr) -> Option<(usize, bool)> {
    let EvalExpr::Func { kernel, args, .. } = expr else {
        return None;
    };
    if args.len() != 1 {
        return None;
    }
    let (name, _, _) = kernel.signature()?;
    let is_upper = match name {
        "lower" => false,
        "upper" => true,
        _ => return None,
    };
    Some((extract_column(&args[0])?, is_upper))
}

/** Match `position(col, 'needle')` or `position_case_insensitive(col, 'needle')`. */
pub(super) fn extract_position_call(expr: &EvalExpr) -> Option<(usize, &[u8], bool)> {
    let EvalExpr::Func { kernel, args, .. } = expr else {
        return None;
    };
    if args.len() != 2 {
        return None;
    }
    let (name, _, _) = kernel.signature()?;
    let ci = match name {
        "position" | "position_utf8" => false,
        "position_case_insensitive" => true,
        _ => return None,
    };
    let col = extract_column(&args[0])?;
    let Value::String(needle) = extract_literal(&args[1])? else {
        return None;
    };
    Some((col, needle.as_ref(), ci))
}

/**
 * Determine whether `position(...) <op> rhs` is equivalent to substring presence (`Some(true)`)
 * or absence (`Some(false)`). Returns `None` for exact-offset checks like `position(...) = 3`.
 */
pub(super) fn position_cmp_is_presence(op: ComparisonOp, rhs: &Value) -> Option<bool> {
    let n = value_to_i128(rhs)?;
    match (op, n) {
        (ComparisonOp::Greater, 0)
        | (ComparisonOp::GreaterOrEquals, 1)
        | (ComparisonOp::NotEquals, 0) => Some(true),
        (ComparisonOp::Equals, 0) | (ComparisonOp::LessOrEquals, 0) | (ComparisonOp::Less, 1) => {
            Some(false)
        }
        _ => None,
    }
}

/** Exact ASCII-only `lower(k) == target` or `upper(k) == target` (matches CoordinatorDB `lower`/`upper`). */
#[inline]
pub(super) fn eq_ascii_folded(k: &[u8], target: &[u8], is_upper: bool) -> bool {
    if k.len() != target.len() {
        return false;
    }
    if is_upper {
        k.iter()
            .zip(target.iter())
            .all(|(&a, &b)| a.to_ascii_uppercase() == b)
    } else {
        k.iter()
            .zip(target.iter())
            .all(|(&a, &b)| a.to_ascii_lowercase() == b)
    }
}

#[inline]
pub(super) fn starts_with_ascii_folded(k: &[u8], prefix: &[u8], is_upper: bool) -> bool {
    if k.len() < prefix.len() {
        return false;
    }
    eq_ascii_folded(&k[..prefix.len()], prefix, is_upper)
}

#[inline]
pub(super) fn contains_bytes(haystack: &[u8], needle: &[u8], case_insensitive: bool) -> bool {
    if needle.is_empty() {
        return true;
    }
    if needle.len() > haystack.len() {
        return false;
    }
    if case_insensitive {
        haystack
            .windows(needle.len())
            .any(|w| w.eq_ignore_ascii_case(needle))
    } else {
        haystack.windows(needle.len()).any(|w| w == needle)
    }
}

pub(super) fn extract_col_modulo_or_bitand(expr: &EvalExpr) -> Option<(usize, ArithmeticOp, i128)> {
    let EvalExpr::Arith {
        op,
        call,
        left,
        right,
        ..
    } = expr
    else {
        return None;
    };
    if !matches!(op, ArithmeticOp::Modulo | ArithmeticOp::BitAnd) {
        return None;
    }
    let arg_types = call.arg_types();
    if arg_types.len() != 2
        || !is_plain_integer_type(&arg_types[0])
        || !is_plain_integer_type(&arg_types[1])
    {
        return None;
    }
    let col = extract_column(left)?;
    let lit = extract_literal(right)?;
    let rhs = value_to_i128(lit)?;
    Some((col, *op, rhs))
}

/** True when a planned comparison uses default raw bytewise ordering with no locale collation. */
#[inline]
pub(super) fn is_binary_compare(call: &Dispatch<CompareSource>) -> bool {
    let col = &call.source().collation;
    col.whole.is_binary() && col.elements.is_none()
}

#[inline]
fn is_plain_integer(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Bool
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Int128
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::UInt128
    )
}

#[inline]
pub(super) fn is_plain_integer_type(ty: &DataType) -> bool {
    is_plain_integer(ty.remove_nullable().remove_low_cardinality())
}

#[inline]
pub(super) fn is_plain_float_or_int(ty: &DataType) -> bool {
    let inner = ty.remove_nullable().remove_low_cardinality();
    is_float_like(inner) || is_plain_integer(inner)
}

#[inline]
pub(super) fn is_plain_string(ty: &DataType) -> bool {
    matches!(
        ty.remove_nullable().remove_low_cardinality(),
        DataType::String
    )
}

/**
 * True when comparing a stored value of `col_ty` against a literal of `rhs_ty` using raw
 * unscaled payload-index keys produces the exact same result as
 * [`CompareKernel`](coordinator_types::CompareKernel).
 *
 * Rejects unit-mismatched temporal comparisons (e.g. `DateTime` vs `Date`, `DateTime64(3)` vs
 * `DateTime64(6)` or `Int64`), scaled `Decimal` literals, and zero-padded `FixedString` literals.
 */
pub(super) fn types_share_raw_order(col_ty: &DataType, rhs_ty: &DataType) -> bool {
    let col = col_ty.remove_nullable().remove_low_cardinality();
    let rhs = rhs_ty.remove_nullable().remove_low_cardinality();
    match col {
        _ if is_plain_integer(col) => is_plain_integer(rhs),
        DataType::Float32 | DataType::Float64 => is_float_like(rhs) || is_plain_integer(rhs),
        DataType::Date | DataType::Date32 => {
            matches!(rhs, DataType::Date | DataType::Date32) || is_plain_integer(rhs)
        }
        DataType::DateTime(_) => matches!(rhs, DataType::DateTime(_)) || is_plain_integer(rhs),
        DataType::DateTime64(p1, _) => matches!(rhs, DataType::DateTime64(p2, _) if p1 == p2),
        DataType::String => matches!(rhs, DataType::String),
        DataType::Uuid => matches!(rhs, DataType::Uuid),
        _ => false,
    }
}

pub(super) fn flip_op(op: ComparisonOp) -> ComparisonOp {
    match op {
        ComparisonOp::Equals => ComparisonOp::Equals,
        ComparisonOp::NotEquals => ComparisonOp::NotEquals,
        ComparisonOp::Less => ComparisonOp::Greater,
        ComparisonOp::LessOrEquals => ComparisonOp::GreaterOrEquals,
        ComparisonOp::Greater => ComparisonOp::Less,
        ComparisonOp::GreaterOrEquals => ComparisonOp::LessOrEquals,
    }
}

#[inline]
pub(super) fn cmp_i128(a: i128, op: ComparisonOp, b: i128) -> bool {
    match op {
        ComparisonOp::Equals => a == b,
        ComparisonOp::NotEquals => a != b,
        ComparisonOp::Less => a < b,
        ComparisonOp::LessOrEquals => a <= b,
        ComparisonOp::Greater => a > b,
        ComparisonOp::GreaterOrEquals => a >= b,
    }
}

#[inline]
pub(super) fn cmp_f64(a: f64, op: ComparisonOp, b: f64) -> bool {
    match op {
        ComparisonOp::Equals => a == b,
        ComparisonOp::NotEquals => a != b,
        ComparisonOp::Less => a < b,
        ComparisonOp::LessOrEquals => a <= b,
        ComparisonOp::Greater => a > b,
        ComparisonOp::GreaterOrEquals => a >= b,
    }
}

pub(super) fn is_integer_like(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Bool
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date
            | DataType::Date32
            | DataType::DateTime(_)
            | DataType::DateTime64(_, _)
    )
}

pub(super) fn is_float_like(ty: &DataType) -> bool {
    matches!(ty, DataType::Float32 | DataType::Float64)
}

pub(super) fn is_signed_int(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::DateTime64(_, _)
    )
}

pub(super) fn value_to_i128(v: &Value) -> Option<i128> {
    match v {
        Value::Int64(n) => Some(*n as i128),
        Value::UInt64(n) => Some(*n as i128),
        Value::Int128(limbs) => Some(coordinator_types::u128_from_limbs(*limbs) as i128),
        Value::UInt128(limbs) => i128::try_from(coordinator_types::u128_from_limbs(*limbs)).ok(),
        _ => None,
    }
}

/**
 * Convert `v` to `f64` only when the conversion is mathematically exact.
 *
 * Integers whose magnitude exceeds `2^53` and cannot be represented exactly in IEEE-754
 * binary64 return `None`, forcing float-vs-integer predicates to fall back to
 * [`CompareKernel`](coordinator_types::CompareKernel)'s exact `compare_int_float`.
 */
pub(super) fn value_to_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Float64(f) => Some(*f),
        Value::Int64(n) => {
            let f = *n as f64;
            ((f as i128) == i128::from(*n)).then_some(f)
        }
        Value::UInt64(n) => {
            let f = *n as f64;
            ((f as i128) == i128::from(*n)).then_some(f)
        }
        _ => None,
    }
}

pub(super) fn value_to_index_key(v: &Value, col_ty: &DataType) -> Option<IndexKey> {
    let inner = col_ty.remove_nullable().remove_low_cardinality();
    if is_integer_like(inner) {
        value_to_i128(v).map(IndexKey::Int)
    } else if matches!(inner, DataType::String) {
        match v {
            Value::String(b) => Some(IndexKey::Bytes(b.to_vec())),
            _ => None,
        }
    } else if matches!(inner, DataType::Uuid) {
        uuid_to_be_bytes(v).map(|b| IndexKey::Bytes(b.to_vec()))
    } else {
        None
    }
}

#[inline]
pub(super) fn uuid_to_be_bytes(v: &Value) -> Option<[u8; 16]> {
    let Value::UInt128(limbs) = v else {
        return None;
    };
    Some(coordinator_types::u128_from_limbs(*limbs).to_be_bytes())
}

#[inline]
pub(super) fn value_to_bytes<'a>(
    v: &'a Value,
    col_ty: &DataType,
    uuid_buf: &'a mut [u8; 16],
) -> Option<&'a [u8]> {
    let inner = col_ty.remove_nullable().remove_low_cardinality();
    if matches!(inner, DataType::String) {
        match v {
            Value::String(b) => Some(b.as_ref()),
            _ => None,
        }
    } else if matches!(inner, DataType::Uuid) {
        *uuid_buf = uuid_to_be_bytes(v)?;
        Some(&uuid_buf[..])
    } else {
        None
    }
}
