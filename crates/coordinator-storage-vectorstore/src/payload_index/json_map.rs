/*!
 * JSON subcolumn and `Map(String, String)` inverted-key encoding, expression extraction,
 * and predicate evaluation.
 */

use coordinator_expr::EvalExpr;
use coordinator_types::{ComparisonOp, DataType, Result, Value};
use roaring::RoaringBitmap;

use super::helpers::{
    all_docs, extract_column, extract_literal, is_plain_integer_type, is_plain_string,
    union_bitmaps, union_index_range, value_to_i128,
};
use super::{ColumnPayloadIndex, SegmentFilterSource};

pub(super) fn is_indexable_string_map(ty: &DataType) -> bool {
    if ty.is_nullable() {
        return false;
    }
    let DataType::Map(def) = ty.remove_low_cardinality() else {
        return false;
    };
    !def.key.is_nullable()
        && !def.value.is_nullable()
        && matches!(def.key.remove_low_cardinality(), DataType::String)
        && matches!(def.value.remove_low_cardinality(), DataType::String)
}

pub(super) fn encode_map_presence_key(key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(3 + key.len());
    out.push(0x00);
    out.extend_from_slice(&(key.len() as u16).to_be_bytes());
    out.extend_from_slice(key);
    out
}

pub(super) fn encode_map_kv_key(key: &[u8], val: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(3 + key.len() + val.len());
    out.push(0x01);
    out.extend_from_slice(&(key.len() as u16).to_be_bytes());
    out.extend_from_slice(key);
    out.extend_from_slice(val);
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum JsonLeafKind {
    String,
    Int64,
    Bool,
}

impl JsonLeafKind {
    #[inline]
    fn tag(self) -> u8 {
        match self {
            Self::String => 0x01,
            Self::Int64 => 0x02,
            Self::Bool => 0x03,
        }
    }
}

fn encode_json_prefix(tag: u8, path: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(3 + path.len());
    out.push(tag);
    out.extend_from_slice(&(path.len() as u16).to_be_bytes());
    out.extend_from_slice(path);
    out
}

pub(super) fn encode_json_str_key(path: &[u8], val: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(3 + path.len() + val.len());
    out.push(JsonLeafKind::String.tag());
    out.extend_from_slice(&(path.len() as u16).to_be_bytes());
    out.extend_from_slice(path);
    out.extend_from_slice(val);
    out
}

/** Order-preserving big-endian encoding of signed `i64` for byte-lexicographical range queries. */
#[inline]
fn encode_i64_order_be(n: i64) -> [u8; 8] {
    ((n as u64) ^ (1u64 << 63)).to_be_bytes()
}

pub(super) fn encode_json_int_key(path: &[u8], n: i64) -> Vec<u8> {
    let mut out = Vec::with_capacity(3 + path.len() + 8);
    out.push(JsonLeafKind::Int64.tag());
    out.extend_from_slice(&(path.len() as u16).to_be_bytes());
    out.extend_from_slice(path);
    out.extend_from_slice(&encode_i64_order_be(n));
    out
}

pub(super) fn encode_json_bool_key(path: &[u8], b: bool) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + path.len());
    out.push(JsonLeafKind::Bool.tag());
    out.extend_from_slice(&(path.len() as u16).to_be_bytes());
    out.extend_from_slice(path);
    out.push(u8::from(b));
    out
}

fn resolve_json_leaf_kind(
    col_ty: &DataType,
    path: &str,
    typed: Option<&DataType>,
) -> Option<JsonLeafKind> {
    if col_ty.is_nullable() {
        return None;
    }
    let DataType::Json(def) = col_ty.remove_low_cardinality() else {
        return None;
    };
    let leaf_ty = match typed {
        Some(t) => t,
        None => {
            let idx = def
                .typed_paths
                .binary_search_by(|(p, _)| p.as_ref().cmp(path))
                .ok()?;
            def.typed_paths[idx].1.remove_nullable()
        }
    };
    match leaf_ty {
        DataType::String => Some(JsonLeafKind::String),
        DataType::Int64 => Some(JsonLeafKind::Int64),
        DataType::Bool => Some(JsonLeafKind::Bool),
        _ => None,
    }
}

pub(super) fn extract_json_subcolumn_for_table<'a>(
    table: &coordinator_catalog::TableDef,
    expr: &'a EvalExpr,
) -> Option<(usize, &'a str, JsonLeafKind)> {
    let EvalExpr::Subcolumn { sub, operand } = expr else {
        return None;
    };
    let col = extract_column(operand)?;
    let col_def = table.columns.get(col)?;
    let (path, typed) = sub.json_leaf_path()?;
    if path.len() > 128 {
        return None;
    }
    let kind = resolve_json_leaf_kind(&col_def.data_type, path, typed)?;
    Some((col, path, kind))
}

pub(super) fn extract_json_subcolumn_for_source<'a>(
    source: &dyn SegmentFilterSource,
    expr: &'a EvalExpr,
) -> Option<(usize, &'a str, JsonLeafKind)> {
    let EvalExpr::Subcolumn { sub, operand } = expr else {
        return None;
    };
    let col = extract_column(operand)?;
    let (_, meta) = source.column_meta(col)?;
    let (path, typed) = sub.json_leaf_path()?;
    if path.len() > 128 {
        return None;
    }
    let kind = resolve_json_leaf_kind(&meta.data_type, path, typed)?;
    Some((col, path, kind))
}

fn json_prefix_bounds(keys: &[Vec<u8>], prefix: &[u8]) -> (usize, usize) {
    let start = keys.partition_point(|k| k.as_slice() < prefix);
    let end = start + keys[start..].partition_point(|k| k.starts_with(prefix));
    (start, end)
}

pub(super) fn eval_json_path_present(
    keys: &[Vec<u8>],
    offsets: &[u32],
    blobs: &[u8],
    path: &[u8],
    kind: JsonLeafKind,
) -> RoaringBitmap {
    let prefix = encode_json_prefix(kind.tag(), path);
    let (lo, hi) = json_prefix_bounds(keys, &prefix);
    union_index_range(offsets, blobs, lo, hi)
}

fn encode_json_target_key(path: &[u8], kind: JsonLeafKind, val: &Value) -> Option<Vec<u8>> {
    match kind {
        JsonLeafKind::String => match val {
            Value::String(s) => Some(encode_json_str_key(path, s.as_ref())),
            _ => None,
        },
        JsonLeafKind::Int64 => {
            let n = i64::try_from(value_to_i128(val)?).ok()?;
            Some(encode_json_int_key(path, n))
        }
        JsonLeafKind::Bool => {
            let b = value_to_i128(val)? != 0;
            Some(encode_json_bool_key(path, b))
        }
    }
}

pub(super) fn eval_json_subcolumn_compare(
    source: &dyn SegmentFilterSource,
    col: usize,
    path: &str,
    kind: JsonLeafKind,
    op: ComparisonOp,
    rhs: &Value,
) -> Result<Option<RoaringBitmap>> {
    let Some((seg_col, _)) = source.column_meta(col) else {
        return Ok(None);
    };
    let Some(ColumnPayloadIndex::InvertedBytes {
        keys,
        offsets,
        blobs,
        ..
    }) = source.payload_index(seg_col)?
    else {
        return Ok(None);
    };
    let Some(target_key) = encode_json_target_key(path.as_bytes(), kind, rhs) else {
        return Ok(None);
    };
    if kind == JsonLeafKind::Bool && !matches!(op, ComparisonOp::Equals | ComparisonOp::NotEquals) {
        return Ok(None);
    }
    match op {
        ComparisonOp::Equals => match keys.binary_search_by(|k| k.as_slice().cmp(&target_key)) {
            Ok(idx) => Ok(Some(ColumnPayloadIndex::decode_blob(offsets, blobs, idx))),
            Err(_) => Ok(Some(RoaringBitmap::new())),
        },
        ComparisonOp::NotEquals => {
            let prefix = encode_json_prefix(kind.tag(), path.as_bytes());
            let (lo, hi) = json_prefix_bounds(keys, &prefix);
            let mut parts = Vec::new();
            for (i, k) in keys[lo..hi].iter().enumerate() {
                if k.as_slice() != target_key.as_slice() {
                    parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, lo + i));
                }
            }
            Ok(Some(union_bitmaps(parts)))
        }
        ComparisonOp::Less => {
            let prefix = encode_json_prefix(kind.tag(), path.as_bytes());
            let (lo, hi) = json_prefix_bounds(keys, &prefix);
            let end = lo + keys[lo..hi].partition_point(|k| k.as_slice() < target_key.as_slice());
            Ok(Some(union_index_range(offsets, blobs, lo, end)))
        }
        ComparisonOp::LessOrEquals => {
            let prefix = encode_json_prefix(kind.tag(), path.as_bytes());
            let (lo, hi) = json_prefix_bounds(keys, &prefix);
            let end = lo + keys[lo..hi].partition_point(|k| k.as_slice() <= target_key.as_slice());
            Ok(Some(union_index_range(offsets, blobs, lo, end)))
        }
        ComparisonOp::Greater => {
            let prefix = encode_json_prefix(kind.tag(), path.as_bytes());
            let (lo, hi) = json_prefix_bounds(keys, &prefix);
            let start =
                lo + keys[lo..hi].partition_point(|k| k.as_slice() <= target_key.as_slice());
            Ok(Some(union_index_range(offsets, blobs, start, hi)))
        }
        ComparisonOp::GreaterOrEquals => {
            let prefix = encode_json_prefix(kind.tag(), path.as_bytes());
            let (lo, hi) = json_prefix_bounds(keys, &prefix);
            let start = lo + keys[lo..hi].partition_point(|k| k.as_slice() < target_key.as_slice());
            Ok(Some(union_index_range(offsets, blobs, start, hi)))
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn eval_json_subcolumn_range(
    source: &dyn SegmentFilterSource,
    col: usize,
    path: &str,
    kind: JsonLeafKind,
    lo_val: &Value,
    lo_inc: bool,
    hi_val: &Value,
    hi_inc: bool,
) -> Result<Option<RoaringBitmap>> {
    if !matches!(kind, JsonLeafKind::Int64 | JsonLeafKind::String) {
        return Ok(None);
    }
    let Some((seg_col, _)) = source.column_meta(col) else {
        return Ok(None);
    };
    let Some(ColumnPayloadIndex::InvertedBytes {
        keys,
        offsets,
        blobs,
        ..
    }) = source.payload_index(seg_col)?
    else {
        return Ok(None);
    };
    let (Some(lo_key), Some(hi_key)) = (
        encode_json_target_key(path.as_bytes(), kind, lo_val),
        encode_json_target_key(path.as_bytes(), kind, hi_val),
    ) else {
        return Ok(None);
    };
    if lo_key > hi_key {
        return Ok(Some(RoaringBitmap::new()));
    }
    let prefix = encode_json_prefix(kind.tag(), path.as_bytes());
    let (p_lo, p_hi) = json_prefix_bounds(keys, &prefix);
    let start = p_lo
        + if lo_inc {
            keys[p_lo..p_hi].partition_point(|k| k.as_slice() < lo_key.as_slice())
        } else {
            keys[p_lo..p_hi].partition_point(|k| k.as_slice() <= lo_key.as_slice())
        };
    let end = p_lo
        + if hi_inc {
            keys[p_lo..p_hi].partition_point(|k| k.as_slice() <= hi_key.as_slice())
        } else {
            keys[p_lo..p_hi].partition_point(|k| k.as_slice() < hi_key.as_slice())
        };
    Ok(Some(union_index_range(offsets, blobs, start, end)))
}

pub(super) fn eval_json_subcolumn_in_list(
    source: &dyn SegmentFilterSource,
    col: usize,
    path: &str,
    kind: JsonLeafKind,
    values: &[Value],
    negated: bool,
) -> Result<Option<RoaringBitmap>> {
    let Some((seg_col, _)) = source.column_meta(col) else {
        return Ok(None);
    };
    let Some(ColumnPayloadIndex::InvertedBytes {
        keys,
        offsets,
        blobs,
        ..
    }) = source.payload_index(seg_col)?
    else {
        return Ok(None);
    };
    let mut parts = Vec::with_capacity(values.len());
    for v in values {
        if let Some(target_key) = encode_json_target_key(path.as_bytes(), kind, v)
            && let Ok(idx) = keys.binary_search_by(|k| k.as_slice().cmp(&target_key))
        {
            parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, idx));
        }
    }
    let matched = union_bitmaps(parts);
    if !negated {
        return Ok(Some(matched));
    }
    let mut present = eval_json_path_present(keys, offsets, blobs, path.as_bytes(), kind);
    present -= matched;
    Ok(Some(present))
}

pub(super) fn extract_map_subscript(expr: &EvalExpr) -> Option<(usize, &[u8])> {
    let EvalExpr::Func { kernel, args, .. } = expr else {
        return None;
    };
    if args.len() != 2
        || !kernel
            .signature()
            .is_some_and(|(name, _, _)| name == "array_element")
    {
        return None;
    }
    let col = extract_column(&args[0])?;
    let Value::String(k) = extract_literal(&args[1])? else {
        return None;
    };
    Some((col, k.as_ref()))
}

pub(super) fn lookup_map_kv_bitmap(
    row_count: u32,
    keys: &[Vec<u8>],
    offsets: &[u32],
    blobs: &[u8],
    map_key: &[u8],
    val: &[u8],
) -> RoaringBitmap {
    let kv = encode_map_kv_key(map_key, val);
    let exact = match keys.binary_search_by(|item| item.as_slice().cmp(kv.as_slice())) {
        Ok(idx) => ColumnPayloadIndex::decode_blob(offsets, blobs, idx),
        Err(_) => RoaringBitmap::new(),
    };
    if !val.is_empty() {
        return exact;
    }
    // Missing map keys evaluate to empty string `""` in Map(String, String).
    let pkey = encode_map_presence_key(map_key);
    let present = match keys.binary_search_by(|item| item.as_slice().cmp(pkey.as_slice())) {
        Ok(idx) => ColumnPayloadIndex::decode_blob(offsets, blobs, idx),
        Err(_) => RoaringBitmap::new(),
    };
    let mut out = all_docs(row_count);
    out -= present;
    out |= exact;
    out
}

#[inline]
pub(super) fn json_rhs_type_ok(kind: JsonLeafKind, rhs_ty: &DataType) -> bool {
    match kind {
        JsonLeafKind::String => is_plain_string(rhs_ty),
        JsonLeafKind::Int64 | JsonLeafKind::Bool => is_plain_integer_type(rhs_ty),
    }
}
