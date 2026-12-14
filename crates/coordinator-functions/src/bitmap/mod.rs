/*!
 * Scalar SQL functions over 64-bit Roaring [`DataType::Bitmap`] values.
 *
 * Set operations (`bitmap_and`, `bitmap_or`, `bitmap_xor`, `bitmap_andnot`) use
 * copy-on-write mutation (`BitmapValue::make_mut`) to avoid redundant clones in chained
 * expressions, and cardinality variants (`bitmap_*_cardinality`) compute exact results
 * directly over containers without materializing an intermediate bitmap.
 */

use coordinator_types::{
    BitmapValue, DataType, Error, ErrorCode, MAX_BITMAP_RANGE_LEN, MAX_BITMAP_TO_ARRAY, Result,
    Value,
};
use roaring::RoaringTreemap;

use crate::builtin::{Body, Call, body, standard_scalar};
use crate::registry::{Arity, FunctionRegistry};
use crate::signature::check_args;

/** Register every scalar `Bitmap` function in `reg`. */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    reg.add_scalar("bitmap_empty", Arity::Exact(0), standard_scalar(empty));
    reg.add_scalar("bitmap_build", Arity::Exact(1), standard_scalar(build));
    reg.add_scalar(
        "bitmap_from_range",
        Arity::Exact(2),
        standard_scalar(from_range),
    );
    reg.add_scalar(
        "bitmap_to_array",
        Arity::Exact(1),
        standard_scalar(to_array),
    );
    reg.add_scalar(
        "bitmap_to_string",
        Arity::Exact(1),
        standard_scalar(to_string),
    );
    reg.add_scalar(
        "bitmap_to_bytes",
        Arity::Exact(1),
        standard_scalar(to_bytes),
    );
    reg.add_scalar(
        "bitmap_from_bytes",
        Arity::Exact(1),
        standard_scalar(from_bytes),
    );

    reg.add_scalar("bitmap_and", Arity::Exact(2), standard_scalar(and));
    reg.add_scalar("bitmap_or", Arity::Exact(2), standard_scalar(or));
    reg.add_scalar("bitmap_xor", Arity::Exact(2), standard_scalar(xor));
    reg.add_scalar("bitmap_andnot", Arity::Exact(2), standard_scalar(andnot));

    reg.add_scalar(
        "bitmap_and_cardinality",
        Arity::Exact(2),
        standard_scalar(and_cardinality),
    );
    reg.add_scalar(
        "bitmap_or_cardinality",
        Arity::Exact(2),
        standard_scalar(or_cardinality),
    );
    reg.add_scalar(
        "bitmap_xor_cardinality",
        Arity::Exact(2),
        standard_scalar(xor_cardinality),
    );
    reg.add_scalar(
        "bitmap_andnot_cardinality",
        Arity::Exact(2),
        standard_scalar(andnot_cardinality),
    );

    reg.add_scalar(
        "bitmap_cardinality",
        Arity::Exact(1),
        standard_scalar(cardinality),
    );
    reg.add_scalar(
        "bitmap_is_empty",
        Arity::Exact(1),
        standard_scalar(is_empty),
    );
    reg.add_scalar(
        "bitmap_contains",
        Arity::Exact(2),
        standard_scalar(contains),
    );
    reg.add_scalar("bitmap_has_all", Arity::Exact(2), standard_scalar(has_all));
    reg.add_scalar("bitmap_has_any", Arity::Exact(2), standard_scalar(has_any));
    reg.add_scalar("bitmap_min", Arity::Exact(1), standard_scalar(min));
    reg.add_scalar("bitmap_max", Arity::Exact(1), standard_scalar(max));
    reg.add_scalar("bitmap_rank", Arity::Exact(2), standard_scalar(rank));
    reg.add_scalar("bitmap_add", Arity::Exact(2), standard_scalar(add));
    reg.add_scalar("bitmap_remove", Arity::Exact(2), standard_scalar(remove));
    reg.add_scalar(
        "bitmap_subset_in_range",
        Arity::Exact(3),
        standard_scalar(subset_in_range),
    );
    reg.add_scalar(
        "bitmap_subset_limit",
        Arity::Exact(3),
        standard_scalar(subset_limit),
    );
}

fn is_bitmap_int(ty: &DataType) -> bool {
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
    )
}

/** Extract an unsigned 64-bit integer from an 8..64-bit integer value, rejecting negatives. */
fn require_u64_elem(value: &Value, signed: bool) -> Result<u64> {
    if signed {
        let n = value.as_i64().unwrap_or(0);
        if n < 0 {
            return Err(Error::new(
                ErrorCode::ArgumentOutOfBound,
                format!("Bitmap element cannot be negative: {n}"),
            ));
        }
        Ok(n as u64)
    } else {
        Ok(value.as_u64().unwrap_or(0))
    }
}

/** Extract an optional non-negative `u64` from an integer value (`None` for negative signed values). */
fn opt_u64_elem(value: &Value, signed: bool) -> Option<u64> {
    if signed {
        let n = value.as_i64().unwrap_or(0);
        (n >= 0).then_some(n as u64)
    } else {
        Some(value.as_u64().unwrap_or(0))
    }
}

fn as_bitmap(v: &Value) -> &BitmapValue {
    v.as_bitmap().expect("validated Bitmap argument")
}

fn empty(_call: &Call, _args: &[DataType]) -> Result<(Body, DataType)> {
    Ok((
        body(|_| Ok(Value::Bitmap(BitmapValue::empty()))),
        DataType::Bitmap,
    ))
}

fn build(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    let DataType::Array(elem) = &args[0] else {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "Illegal type {} of argument 1 of function {}: expected Array of integers",
                args[0], call.name
            ),
        ));
    };
    let inner = elem.base();
    if *inner == DataType::Nothing {
        return Ok((
            body(|_| Ok(Value::Bitmap(BitmapValue::empty()))),
            DataType::Bitmap,
        ));
    }
    if !is_bitmap_int(inner) {
        return Err(Error::new(
            ErrorCode::IllegalTypeOfArgument,
            format!(
                "Illegal element type {inner} in argument 1 of function {}: expected 8..64-bit integer",
                call.name
            ),
        ));
    }
    let signed = !inner.is_unsigned_integer();
    Ok((
        body(move |v| {
            let Value::Array(items) = &v[0] else {
                return Ok(Value::Bitmap(BitmapValue::empty()));
            };
            let mut map = RoaringTreemap::new();
            for item in items.iter() {
                if item.is_null() {
                    continue;
                }
                map.insert(require_u64_elem(item, signed)?);
            }
            Ok(Value::Bitmap(BitmapValue::from_treemap(map)))
        }),
        DataType::Bitmap,
    ))
}

fn from_range(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| is_bitmap_int(t))?;
    let start_signed = !args[0].is_unsigned_integer();
    let end_signed = !args[1].is_unsigned_integer();
    Ok((
        body(move |v| {
            let start = require_u64_elem(&v[0], start_signed)?;
            let end = require_u64_elem(&v[1], end_signed)?;
            if start >= end {
                return Ok(Value::Bitmap(BitmapValue::empty()));
            }
            let len = end - start;
            if len > MAX_BITMAP_RANGE_LEN {
                return Err(Error::new(
                    ErrorCode::ArgumentOutOfBound,
                    format!(
                        "bitmap_from_range span {len} exceeds maximum allowed span ({MAX_BITMAP_RANGE_LEN})"
                    ),
                ));
            }
            let mut map = RoaringTreemap::new();
            map.insert_range(start..end);
            Ok(Value::Bitmap(BitmapValue::from_treemap(map)))
        }),
        DataType::Bitmap,
    ))
}

fn to_array(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| *t == DataType::Bitmap)?;
    Ok((
        body(|v| {
            let bm = as_bitmap(&v[0]);
            if bm.len() > MAX_BITMAP_TO_ARRAY as u64 {
                return Err(Error::new(
                    ErrorCode::TooLargeArraySize,
                    format!(
                        "Bitmap cardinality {} exceeds bitmap_to_array limit ({MAX_BITMAP_TO_ARRAY})",
                        bm.len()
                    ),
                ));
            }
            let items: Vec<Value> = bm.as_treemap().iter().map(Value::UInt64).collect();
            Ok(Value::Array(items.into()))
        }),
        DataType::array(DataType::UInt64),
    ))
}

fn to_string(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| *t == DataType::Bitmap)?;
    Ok((
        body(|v| {
            let text = as_bitmap(&v[0]).to_element_string()?;
            Ok(Value::String(text.into_bytes().into()))
        }),
        DataType::String,
    ))
}

fn to_bytes(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| *t == DataType::Bitmap)?;
    Ok((
        body(|v| {
            let bm = as_bitmap(&v[0]);
            let mut out = Vec::with_capacity(bm.encoded_len());
            bm.to_bytes(&mut out);
            Ok(Value::String(out.into()))
        }),
        DataType::String,
    ))
}

fn from_bytes(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| t.is_string_or_fixed_string())?;
    Ok((
        body(|v| {
            let bytes = v[0].as_bytes().unwrap_or_default();
            Ok(Value::Bitmap(BitmapValue::from_bytes(bytes)?))
        }),
        DataType::Bitmap,
    ))
}

fn and(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| *t == DataType::Bitmap)?;
    Ok((
        body(|v| {
            let a = as_bitmap(&v[0]);
            let b = as_bitmap(&v[1]);
            if a.is_empty() || b.is_empty() {
                return Ok(Value::Bitmap(BitmapValue::empty()));
            }
            let map = a.as_treemap() & b.as_treemap();
            Ok(Value::Bitmap(BitmapValue::from_treemap(map)))
        }),
        DataType::Bitmap,
    ))
}

fn or(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| *t == DataType::Bitmap)?;
    Ok((
        body(|v| {
            let a = as_bitmap(&v[0]);
            let b = as_bitmap(&v[1]);
            if a.is_empty() {
                return Ok(Value::Bitmap(b.clone()));
            }
            if b.is_empty() {
                return Ok(Value::Bitmap(a.clone()));
            }
            let map = a.as_treemap() | b.as_treemap();
            Ok(Value::Bitmap(BitmapValue::from_treemap(map)))
        }),
        DataType::Bitmap,
    ))
}

fn xor(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| *t == DataType::Bitmap)?;
    Ok((
        body(|v| {
            let a = as_bitmap(&v[0]);
            let b = as_bitmap(&v[1]);
            if a.is_empty() {
                return Ok(Value::Bitmap(b.clone()));
            }
            if b.is_empty() {
                return Ok(Value::Bitmap(a.clone()));
            }
            let map = a.as_treemap() ^ b.as_treemap();
            Ok(Value::Bitmap(BitmapValue::from_treemap(map)))
        }),
        DataType::Bitmap,
    ))
}

fn andnot(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| *t == DataType::Bitmap)?;
    Ok((
        body(|v| {
            let a = as_bitmap(&v[0]);
            let b = as_bitmap(&v[1]);
            if a.is_empty() {
                return Ok(Value::Bitmap(BitmapValue::empty()));
            }
            if b.is_empty() {
                return Ok(Value::Bitmap(a.clone()));
            }
            let map = a.as_treemap() - b.as_treemap();
            Ok(Value::Bitmap(BitmapValue::from_treemap(map)))
        }),
        DataType::Bitmap,
    ))
}

fn and_cardinality(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| *t == DataType::Bitmap)?;
    Ok((
        body(|v| {
            let a = as_bitmap(&v[0]).as_treemap();
            let b = as_bitmap(&v[1]).as_treemap();
            Ok(Value::UInt64(a.intersection_len(b)))
        }),
        DataType::UInt64,
    ))
}

fn or_cardinality(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| *t == DataType::Bitmap)?;
    Ok((
        body(|v| {
            let a = as_bitmap(&v[0]).as_treemap();
            let b = as_bitmap(&v[1]).as_treemap();
            Ok(Value::UInt64(a.union_len(b)))
        }),
        DataType::UInt64,
    ))
}

fn xor_cardinality(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| *t == DataType::Bitmap)?;
    Ok((
        body(|v| {
            let a = as_bitmap(&v[0]).as_treemap();
            let b = as_bitmap(&v[1]).as_treemap();
            Ok(Value::UInt64(a.symmetric_difference_len(b)))
        }),
        DataType::UInt64,
    ))
}

fn andnot_cardinality(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| *t == DataType::Bitmap)?;
    Ok((
        body(|v| {
            let a = as_bitmap(&v[0]).as_treemap();
            let b = as_bitmap(&v[1]).as_treemap();
            Ok(Value::UInt64(a.difference_len(b)))
        }),
        DataType::UInt64,
    ))
}

fn cardinality(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| *t == DataType::Bitmap)?;
    Ok((
        body(|v| Ok(Value::UInt64(as_bitmap(&v[0]).len()))),
        DataType::UInt64,
    ))
}

fn is_empty(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| *t == DataType::Bitmap)?;
    Ok((
        body(|v| Ok(Value::UInt64(u64::from(as_bitmap(&v[0]).is_empty())))),
        DataType::Bool,
    ))
}

fn contains(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |i, t| {
        if i == 0 {
            *t == DataType::Bitmap
        } else {
            is_bitmap_int(t)
        }
    })?;
    let signed = !args[1].is_unsigned_integer();
    Ok((
        body(move |v| {
            let hit = opt_u64_elem(&v[1], signed)
                .is_some_and(|x| as_bitmap(&v[0]).as_treemap().contains(x));
            Ok(Value::UInt64(u64::from(hit)))
        }),
        DataType::Bool,
    ))
}

fn has_all(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| *t == DataType::Bitmap)?;
    Ok((
        body(|v| {
            let a = as_bitmap(&v[0]).as_treemap();
            let b = as_bitmap(&v[1]).as_treemap();
            Ok(Value::UInt64(u64::from(b.is_subset(a))))
        }),
        DataType::Bool,
    ))
}

fn has_any(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| *t == DataType::Bitmap)?;
    Ok((
        body(|v| {
            let a = as_bitmap(&v[0]).as_treemap();
            let b = as_bitmap(&v[1]).as_treemap();
            Ok(Value::UInt64(u64::from(!a.is_disjoint(b))))
        }),
        DataType::Bool,
    ))
}

fn min(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| *t == DataType::Bitmap)?;
    Ok((
        body(|v| {
            Ok(match as_bitmap(&v[0]).as_treemap().min() {
                Some(m) => Value::UInt64(m),
                None => Value::Null,
            })
        }),
        DataType::UInt64.make_nullable(),
    ))
}

fn max(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |_, t| *t == DataType::Bitmap)?;
    Ok((
        body(|v| {
            Ok(match as_bitmap(&v[0]).as_treemap().max() {
                Some(m) => Value::UInt64(m),
                None => Value::Null,
            })
        }),
        DataType::UInt64.make_nullable(),
    ))
}

fn rank(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |i, t| {
        if i == 0 {
            *t == DataType::Bitmap
        } else {
            is_bitmap_int(t)
        }
    })?;
    let signed = !args[1].is_unsigned_integer();
    Ok((
        body(move |v| {
            let r =
                opt_u64_elem(&v[1], signed).map_or(0, |x| as_bitmap(&v[0]).as_treemap().rank(x));
            Ok(Value::UInt64(r))
        }),
        DataType::UInt64,
    ))
}

fn add(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |i, t| {
        if i == 0 {
            *t == DataType::Bitmap
        } else {
            is_bitmap_int(t)
        }
    })?;
    let signed = !args[1].is_unsigned_integer();
    Ok((
        body(move |v| {
            let x = require_u64_elem(&v[1], signed)?;
            let mut bm = as_bitmap(&v[0]).clone();
            if !bm.as_treemap().contains(x) {
                bm.make_mut().insert(x);
            }
            Ok(Value::Bitmap(bm))
        }),
        DataType::Bitmap,
    ))
}

fn remove(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |i, t| {
        if i == 0 {
            *t == DataType::Bitmap
        } else {
            is_bitmap_int(t)
        }
    })?;
    let signed = !args[1].is_unsigned_integer();
    Ok((
        body(move |v| {
            let mut bm = as_bitmap(&v[0]).clone();
            if let Some(x) = opt_u64_elem(&v[1], signed)
                && bm.as_treemap().contains(x)
            {
                bm.make_mut().remove(x);
                if bm.is_empty() {
                    return Ok(Value::Bitmap(BitmapValue::empty()));
                }
            }
            Ok(Value::Bitmap(bm))
        }),
        DataType::Bitmap,
    ))
}

fn subset_in_range(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |i, t| {
        if i == 0 {
            *t == DataType::Bitmap
        } else {
            is_bitmap_int(t)
        }
    })?;
    let start_signed = !args[1].is_unsigned_integer();
    let end_signed = !args[2].is_unsigned_integer();
    Ok((
        body(move |v| {
            let start = require_u64_elem(&v[1], start_signed)?;
            let end = require_u64_elem(&v[2], end_signed)?;
            let src = as_bitmap(&v[0]).as_treemap();
            if src.is_empty() || start >= end {
                return Ok(Value::Bitmap(BitmapValue::empty()));
            }
            let hi_start = (start >> 32) as u32;
            let lo_start = start as u32;
            let last = end - 1;
            let hi_end = (last >> 32) as u32;
            let lo_end = last as u32;
            let mut out = RoaringTreemap::new();
            for (hi, chunk) in src.bitmaps() {
                if hi < hi_start {
                    continue;
                }
                if hi > hi_end {
                    break;
                }
                let base = u64::from(hi) << 32;
                let min_lo = if hi == hi_start { lo_start } else { 0 };
                let max_lo = if hi == hi_end { lo_end } else { u32::MAX };
                for lo in chunk.iter() {
                    if lo < min_lo {
                        continue;
                    }
                    if lo > max_lo {
                        break;
                    }
                    out.insert(base | u64::from(lo));
                }
            }
            Ok(Value::Bitmap(BitmapValue::from_treemap(out)))
        }),
        DataType::Bitmap,
    ))
}

fn subset_limit(call: &Call, args: &[DataType]) -> Result<(Body, DataType)> {
    check_args(&call.name, args, |i, t| {
        if i == 0 {
            *t == DataType::Bitmap
        } else {
            is_bitmap_int(t)
        }
    })?;
    let off_signed = !args[1].is_unsigned_integer();
    let lim_signed = !args[2].is_unsigned_integer();
    Ok((
        body(move |v| {
            let offset = require_u64_elem(&v[1], off_signed)?;
            let limit = require_u64_elem(&v[2], lim_signed)?;
            let src = as_bitmap(&v[0]).as_treemap();
            if src.is_empty() || limit == 0 || offset >= src.len() {
                return Ok(Value::Bitmap(BitmapValue::empty()));
            }
            let mut out = RoaringTreemap::new();
            let mut to_skip = offset;
            let mut remaining = limit;
            for (hi, chunk) in src.bitmaps() {
                let chunk_len = chunk.len();
                if to_skip >= chunk_len {
                    to_skip -= chunk_len;
                    continue;
                }
                let base = u64::from(hi) << 32;
                let skip_in_chunk = usize::try_from(to_skip).unwrap_or(usize::MAX);
                to_skip = 0;
                for lo in chunk.iter().skip(skip_in_chunk) {
                    if remaining == 0 {
                        break;
                    }
                    out.insert(base | u64::from(lo));
                    remaining -= 1;
                }
                if remaining == 0 {
                    break;
                }
            }
            Ok(Value::Bitmap(BitmapValue::from_treemap(out)))
        }),
        DataType::Bitmap,
    ))
}
