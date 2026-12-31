/*!
 * Direct fixed-width column disk scans, candidate-restricted reads, and `O(log N)` binary
 * searches over sorted integer and floating-point segment column files.
 */

use coordinator_types::{ArithmeticOp, ComparisonOp, Result};
use roaring::RoaringBitmap;

use super::RESTRICTED_SCAN_LIMIT;
use super::helpers::{cmp_f64, cmp_i128};

pub(super) fn filter_restricted_int_compare(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    signed: bool,
    restrict: &RoaringBitmap,
    op: ComparisonOp,
    target: i128,
) -> Result<RoaringBitmap> {
    let mut out = RoaringBitmap::new();
    let (Some(min_doc), Some(max_doc)) = (restrict.min(), restrict.max()) else {
        return Ok(out);
    };
    let span_bytes = ((max_doc - min_doc + 1) as usize).saturating_mul(width);
    let max_dense_bytes = (restrict.len() as usize).saturating_mul(512);
    if restrict.len() >= 16 && span_bytes <= (2 << 20) && span_bytes <= max_dense_bytes {
        let mut buf = vec![0u8; span_bytes];
        file.read_exact_at(&mut buf, u64::from(min_doc) * (width as u64))?;
        for doc in restrict.iter() {
            let off = ((doc - min_doc) as usize) * width;
            let v = decode_int_le(&buf[off..off + width], signed);
            if cmp_i128(v, op, target) {
                out.insert(doc);
            }
        }
        return Ok(out);
    }
    let mut buf = [0u8; 16];
    for doc in restrict.iter() {
        file.read_exact_at(&mut buf[..width], u64::from(doc) * (width as u64))?;
        let v = decode_int_le(&buf[..width], signed);
        if cmp_i128(v, op, target) {
            out.insert(doc);
        }
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn filter_restricted_int_range(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    signed: bool,
    restrict: &RoaringBitmap,
    lo: i128,
    lo_inc: bool,
    hi: i128,
    hi_inc: bool,
) -> Result<RoaringBitmap> {
    let mut out = RoaringBitmap::new();
    let (Some(min_doc), Some(max_doc)) = (restrict.min(), restrict.max()) else {
        return Ok(out);
    };
    let span_bytes = ((max_doc - min_doc + 1) as usize).saturating_mul(width);
    let max_dense_bytes = (restrict.len() as usize).saturating_mul(512);
    if restrict.len() >= 16 && span_bytes <= (2 << 20) && span_bytes <= max_dense_bytes {
        let mut buf = vec![0u8; span_bytes];
        file.read_exact_at(&mut buf, u64::from(min_doc) * (width as u64))?;
        for doc in restrict.iter() {
            let off = ((doc - min_doc) as usize) * width;
            let v = decode_int_le(&buf[off..off + width], signed);
            let ok_lo = if lo_inc { v >= lo } else { v > lo };
            let ok_hi = if hi_inc { v <= hi } else { v < hi };
            if ok_lo && ok_hi {
                out.insert(doc);
            }
        }
        return Ok(out);
    }
    let mut buf = [0u8; 16];
    for doc in restrict.iter() {
        file.read_exact_at(&mut buf[..width], u64::from(doc) * (width as u64))?;
        let v = decode_int_le(&buf[..width], signed);
        let ok_lo = if lo_inc { v >= lo } else { v > lo };
        let ok_hi = if hi_inc { v <= hi } else { v < hi };
        if ok_lo && ok_hi {
            out.insert(doc);
        }
    }
    Ok(out)
}

pub(super) fn filter_restricted_float_compare(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    restrict: &RoaringBitmap,
    op: ComparisonOp,
    target: f64,
) -> Result<RoaringBitmap> {
    let mut out = RoaringBitmap::new();
    let (Some(min_doc), Some(max_doc)) = (restrict.min(), restrict.max()) else {
        return Ok(out);
    };
    let span_bytes = ((max_doc - min_doc + 1) as usize).saturating_mul(width);
    let max_dense_bytes = (restrict.len() as usize).saturating_mul(512);
    if restrict.len() >= 16 && span_bytes <= (2 << 20) && span_bytes <= max_dense_bytes {
        let mut buf = vec![0u8; span_bytes];
        file.read_exact_at(&mut buf, u64::from(min_doc) * (width as u64))?;
        for doc in restrict.iter() {
            let off = ((doc - min_doc) as usize) * width;
            let v = decode_float_le(&buf[off..off + width]);
            if cmp_f64(v, op, target) {
                out.insert(doc);
            }
        }
        return Ok(out);
    }
    let mut buf = [0u8; 8];
    for doc in restrict.iter() {
        file.read_exact_at(&mut buf[..width], u64::from(doc) * (width as u64))?;
        let v = decode_float_le(&buf[..width]);
        if cmp_f64(v, op, target) {
            out.insert(doc);
        }
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn filter_restricted_float_range(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    restrict: &RoaringBitmap,
    lo: f64,
    lo_inc: bool,
    hi: f64,
    hi_inc: bool,
) -> Result<RoaringBitmap> {
    let mut out = RoaringBitmap::new();
    let (Some(min_doc), Some(max_doc)) = (restrict.min(), restrict.max()) else {
        return Ok(out);
    };
    let span_bytes = ((max_doc - min_doc + 1) as usize).saturating_mul(width);
    let max_dense_bytes = (restrict.len() as usize).saturating_mul(512);
    if restrict.len() >= 16 && span_bytes <= (2 << 20) && span_bytes <= max_dense_bytes {
        let mut buf = vec![0u8; span_bytes];
        file.read_exact_at(&mut buf, u64::from(min_doc) * (width as u64))?;
        if width == 8 && lo_inc && hi_inc {
            for doc in restrict.iter() {
                let off = ((doc - min_doc) as usize) * 8;
                let v = f64::from_le_bytes([
                    buf[off],
                    buf[off + 1],
                    buf[off + 2],
                    buf[off + 3],
                    buf[off + 4],
                    buf[off + 5],
                    buf[off + 6],
                    buf[off + 7],
                ]);
                if v >= lo && v <= hi {
                    out.insert(doc);
                }
            }
            return Ok(out);
        }
        for doc in restrict.iter() {
            let off = ((doc - min_doc) as usize) * width;
            let v = decode_float_le(&buf[off..off + width]);
            if !v.is_nan() {
                let ok_lo = if lo_inc { v >= lo } else { v > lo };
                let ok_hi = if hi_inc { v <= hi } else { v < hi };
                if ok_lo && ok_hi {
                    out.insert(doc);
                }
            }
        }
        return Ok(out);
    }
    let mut buf = [0u8; 8];
    for doc in restrict.iter() {
        file.read_exact_at(&mut buf[..width], u64::from(doc) * (width as u64))?;
        let v = decode_float_le(&buf[..width]);
        if !v.is_nan() {
            let ok_lo = if lo_inc { v >= lo } else { v > lo };
            let ok_hi = if hi_inc { v <= hi } else { v < hi };
            if ok_lo && ok_hi {
                out.insert(doc);
            }
        }
    }
    Ok(out)
}

/** Fast O(log N) binary search on a sorted fixed-width integer disk column. */
pub(super) fn binary_search_sorted_int(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    signed: bool,
    rows: u32,
    op: ComparisonOp,
    target: i128,
) -> Result<RoaringBitmap> {
    let mut bm = RoaringBitmap::new();
    match op {
        ComparisonOp::Equals => {
            let lo = lower_bound_int(file, width, signed, rows, target, false)?;
            let hi = lower_bound_int(file, width, signed, rows, target, true)?;
            if lo < hi {
                bm.insert_range(lo..hi);
            }
        }
        ComparisonOp::NotEquals => {
            let lo = lower_bound_int(file, width, signed, rows, target, false)?;
            let hi = lower_bound_int(file, width, signed, rows, target, true)?;
            if lo > 0 {
                bm.insert_range(0..lo);
            }
            if hi < rows {
                bm.insert_range(hi..rows);
            }
        }
        ComparisonOp::Less => {
            let hi = lower_bound_int(file, width, signed, rows, target, false)?;
            if hi > 0 {
                bm.insert_range(0..hi);
            }
        }
        ComparisonOp::LessOrEquals => {
            let hi = lower_bound_int(file, width, signed, rows, target, true)?;
            if hi > 0 {
                bm.insert_range(0..hi);
            }
        }
        ComparisonOp::Greater => {
            let lo = lower_bound_int(file, width, signed, rows, target, true)?;
            if lo < rows {
                bm.insert_range(lo..rows);
            }
        }
        ComparisonOp::GreaterOrEquals => {
            let lo = lower_bound_int(file, width, signed, rows, target, false)?;
            if lo < rows {
                bm.insert_range(lo..rows);
            }
        }
    }
    Ok(bm)
}

pub(super) fn lower_bound_int(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    signed: bool,
    rows: u32,
    target: i128,
    upper: bool,
) -> Result<u32> {
    let mut lo = 0u32;
    let mut hi = rows;
    let mut buf = [0u8; 16];
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        file.read_exact_at(&mut buf[..width], u64::from(mid) * (width as u64))?;
        let v = decode_int_le(&buf[..width], signed);
        let go_right = if upper { v <= target } else { v < target };
        if go_right {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    Ok(lo)
}

pub(super) fn binary_search_sorted_float(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    rows: u32,
    op: ComparisonOp,
    target: f64,
) -> Result<RoaringBitmap> {
    let mut bm = RoaringBitmap::new();
    match op {
        ComparisonOp::Equals => {
            let lo = lower_bound_float(file, width, rows, target, false)?;
            let hi = lower_bound_float(file, width, rows, target, true)?;
            if lo < hi {
                bm.insert_range(lo..hi);
            }
        }
        ComparisonOp::NotEquals => {
            let lo = lower_bound_float(file, width, rows, target, false)?;
            let hi = lower_bound_float(file, width, rows, target, true)?;
            if lo > 0 {
                bm.insert_range(0..lo);
            }
            if hi < rows {
                bm.insert_range(hi..rows);
            }
        }
        ComparisonOp::Less => {
            let hi = lower_bound_float(file, width, rows, target, false)?;
            if hi > 0 {
                bm.insert_range(0..hi);
            }
        }
        ComparisonOp::LessOrEquals => {
            let hi = lower_bound_float(file, width, rows, target, true)?;
            if hi > 0 {
                bm.insert_range(0..hi);
            }
        }
        ComparisonOp::Greater => {
            let lo = lower_bound_float(file, width, rows, target, true)?;
            if lo < rows {
                bm.insert_range(lo..rows);
            }
        }
        ComparisonOp::GreaterOrEquals => {
            let lo = lower_bound_float(file, width, rows, target, false)?;
            if lo < rows {
                bm.insert_range(lo..rows);
            }
        }
    }
    Ok(bm)
}

pub(super) fn lower_bound_float(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    rows: u32,
    target: f64,
    upper: bool,
) -> Result<u32> {
    let mut lo = 0u32;
    let mut hi = rows;
    let mut buf = [0u8; 8];
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        file.read_exact_at(&mut buf[..width], u64::from(mid) * (width as u64))?;
        let v = decode_float_le(&buf[..width]);
        let go_right = if upper { v <= target } else { v < target };
        if go_right {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    Ok(lo)
}

pub(super) fn scan_fixed_int_in_set(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    signed: bool,
    rows: u32,
    targets: &std::collections::HashSet<i128>,
    restrict: Option<&RoaringBitmap>,
) -> Result<RoaringBitmap> {
    let mut bm = RoaringBitmap::new();
    if targets.is_empty() || rows == 0 {
        return Ok(bm);
    }
    if let Some(r) = restrict
        && r.len() <= RESTRICTED_SCAN_LIMIT
    {
        let (Some(min_doc), Some(max_doc)) = (r.min(), r.max()) else {
            return Ok(bm);
        };
        let span_bytes = ((max_doc - min_doc + 1) as usize).saturating_mul(width);
        if r.len() >= 16 && span_bytes <= (2 << 20) {
            let mut buf = vec![0u8; span_bytes];
            file.read_exact_at(&mut buf, u64::from(min_doc) * (width as u64))?;
            for doc in r.iter() {
                let off = ((doc - min_doc) as usize) * width;
                let v = decode_int_le(&buf[off..off + width], signed);
                if targets.contains(&v) {
                    bm.insert(doc);
                }
            }
            return Ok(bm);
        }
        let mut buf = [0u8; 16];
        for doc in r.iter() {
            file.read_exact_at(&mut buf[..width], u64::from(doc) * (width as u64))?;
            let v = decode_int_le(&buf[..width], signed);
            if targets.contains(&v) {
                bm.insert(doc);
            }
        }
        return Ok(bm);
    }
    const CHUNK_ROWS: usize = 16_384;
    let mut buf = vec![0u8; CHUNK_ROWS * width];
    let mut start = 0u32;
    while start < rows {
        let count = ((rows - start) as usize).min(CHUNK_ROWS);
        let byte_len = count * width;
        file.read_exact_at(&mut buf[..byte_len], u64::from(start) * (width as u64))?;
        for i in 0..count {
            let v = decode_int_le(&buf[i * width..(i + 1) * width], signed);
            if targets.contains(&v) {
                bm.insert(start + i as u32);
            }
        }
        start += count as u32;
    }
    Ok(bm)
}

/**
 * Multi-key lookup on a sorted fixed-width integer disk column:
 * - For compact columns (`<= 256 KiB`) with `>= 4` targets: 1 bulk `pread` + in-RAM binary searches.
 * - Otherwise: per-target `O(log N)` binary searches with monotonic `lo` advancing.
 */
pub(super) fn binary_search_sorted_int_multi(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    signed: bool,
    rows: u32,
    sorted_targets: &[i128],
) -> Result<RoaringBitmap> {
    let mut bm = RoaringBitmap::new();
    if sorted_targets.is_empty() || rows == 0 {
        return Ok(bm);
    }
    let total_bytes = (rows as usize).saturating_mul(width);
    if sorted_targets.len() >= 4 && total_bytes <= (256 << 10) {
        let mut buf = vec![0u8; total_bytes];
        file.read_exact_at(&mut buf, 0)?;
        let n = rows as usize;
        let mut base_lo = 0usize;
        for &target in sorted_targets {
            let mut lo = base_lo;
            let mut hi = n;
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                let v = decode_int_le(&buf[mid * width..(mid + 1) * width], signed);
                if v < target {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            let start = lo;
            while lo < n && decode_int_le(&buf[lo * width..(lo + 1) * width], signed) == target {
                lo += 1;
            }
            if start < lo {
                bm.insert_range((start as u32)..(lo as u32));
            }
            base_lo = lo;
            if base_lo >= n {
                break;
            }
        }
        return Ok(bm);
    }
    for &t in sorted_targets {
        bm |= binary_search_sorted_int(file, width, signed, rows, ComparisonOp::Equals, t)?;
    }
    Ok(bm)
}

pub(super) fn scan_fixed_int_compare(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    signed: bool,
    rows: u32,
    op: ComparisonOp,
    target: i128,
) -> Result<RoaringBitmap> {
    let mut bm = RoaringBitmap::new();
    const CHUNK_ROWS: usize = 16_384;
    let mut buf = vec![0u8; CHUNK_ROWS * width];
    let mut start = 0u32;
    while start < rows {
        let count = ((rows - start) as usize).min(CHUNK_ROWS);
        let byte_len = count * width;
        file.read_exact_at(&mut buf[..byte_len], u64::from(start) * (width as u64))?;
        for i in 0..count {
            let v = decode_int_le(&buf[i * width..(i + 1) * width], signed);
            if cmp_i128(v, op, target) {
                bm.insert(start + i as u32);
            }
        }
        start += count as u32;
    }
    Ok(bm)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn scan_fixed_int_range(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    signed: bool,
    rows: u32,
    lo: i128,
    lo_inc: bool,
    hi: i128,
    hi_inc: bool,
) -> Result<RoaringBitmap> {
    let mut bm = RoaringBitmap::new();
    const CHUNK_ROWS: usize = 16_384;
    let mut buf = vec![0u8; CHUNK_ROWS * width];
    let mut start = 0u32;
    while start < rows {
        let count = ((rows - start) as usize).min(CHUNK_ROWS);
        let byte_len = count * width;
        file.read_exact_at(&mut buf[..byte_len], u64::from(start) * (width as u64))?;
        for i in 0..count {
            let v = decode_int_le(&buf[i * width..(i + 1) * width], signed);
            let ok_lo = if lo_inc { v >= lo } else { v > lo };
            let ok_hi = if hi_inc { v <= hi } else { v < hi };
            if ok_lo && ok_hi {
                bm.insert(start + i as u32);
            }
        }
        start += count as u32;
    }
    Ok(bm)
}

pub(super) fn scan_fixed_float_compare(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    rows: u32,
    op: ComparisonOp,
    target: f64,
) -> Result<RoaringBitmap> {
    let mut bm = RoaringBitmap::new();
    const CHUNK_ROWS: usize = 16_384;
    let mut buf = vec![0u8; CHUNK_ROWS * width];
    let mut start = 0u32;
    while start < rows {
        let count = ((rows - start) as usize).min(CHUNK_ROWS);
        let byte_len = count * width;
        file.read_exact_at(&mut buf[..byte_len], u64::from(start) * (width as u64))?;
        for i in 0..count {
            let v = decode_float_le(&buf[i * width..(i + 1) * width]);
            if cmp_f64(v, op, target) {
                bm.insert(start + i as u32);
            }
        }
        start += count as u32;
    }
    Ok(bm)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn scan_fixed_float_range(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    rows: u32,
    lo: f64,
    lo_inc: bool,
    hi: f64,
    hi_inc: bool,
) -> Result<RoaringBitmap> {
    let mut bm = RoaringBitmap::new();
    const CHUNK_ROWS: usize = 16_384;
    let mut buf = vec![0u8; CHUNK_ROWS * width];
    let mut start = 0u32;
    if width == 8 && lo_inc && hi_inc {
        while start < rows {
            let count = ((rows - start) as usize).min(CHUNK_ROWS);
            let byte_len = count * 8;
            file.read_exact_at(&mut buf[..byte_len], u64::from(start) * 8)?;
            for (i, chunk) in buf[..byte_len].as_chunks::<8>().0.iter().enumerate() {
                let v = f64::from_le_bytes(*chunk);
                if v >= lo && v <= hi {
                    bm.insert(start + i as u32);
                }
            }
            start += count as u32;
        }
        return Ok(bm);
    }
    while start < rows {
        let count = ((rows - start) as usize).min(CHUNK_ROWS);
        let byte_len = count * width;
        file.read_exact_at(&mut buf[..byte_len], u64::from(start) * (width as u64))?;
        for i in 0..count {
            let v = decode_float_le(&buf[i * width..(i + 1) * width]);
            if !v.is_nan() {
                let ok_lo = if lo_inc { v >= lo } else { v > lo };
                let ok_hi = if hi_inc { v <= hi } else { v < hi };
                if ok_lo && ok_hi {
                    bm.insert(start + i as u32);
                }
            }
        }
        start += count as u32;
    }
    Ok(bm)
}

/**
 * Tight unboxed chunked scan for `col % d <op> target` and `col & mask <op> target` on
 * high-cardinality fixed-width integer columns (with power-of-two bitmask fast path).
 */
#[allow(clippy::too_many_arguments)]
pub(super) fn scan_fixed_int_arith_compare(
    file: &std::sync::Arc<dyn coordinator_files::StoreFile>,
    width: usize,
    signed: bool,
    rows: u32,
    arith_op: ArithmeticOp,
    rhs: i128,
    cmp_op: ComparisonOp,
    target: i128,
) -> Result<RoaringBitmap> {
    let mut bm = RoaringBitmap::new();
    const CHUNK_ROWS: usize = 16_384;
    let mut buf = vec![0u8; CHUNK_ROWS * width];
    let mut start = 0u32;

    if !signed
        && width == 8
        && arith_op == ArithmeticOp::Modulo
        && cmp_op == ComparisonOp::Equals
        && let (Ok(rhs_u64), Ok(rem)) = (u64::try_from(rhs), u64::try_from(target))
        && rhs_u64 > 0
        && rhs_u64.is_power_of_two()
    {
        let mask = rhs_u64 - 1;
        while start < rows {
            let count = ((rows - start) as usize).min(CHUNK_ROWS);
            let byte_len = count * 8;
            file.read_exact_at(&mut buf[..byte_len], u64::from(start) * 8)?;
            for (i, chunk) in buf[..byte_len].as_chunks::<8>().0.iter().enumerate() {
                let v = u64::from_le_bytes(*chunk);
                if (v & mask) == rem {
                    bm.insert(start + i as u32);
                }
            }
            start += count as u32;
        }
        return Ok(bm);
    }

    while start < rows {
        let count = ((rows - start) as usize).min(CHUNK_ROWS);
        let byte_len = count * width;
        file.read_exact_at(&mut buf[..byte_len], u64::from(start) * (width as u64))?;
        for i in 0..count {
            let v = decode_int_le(&buf[i * width..(i + 1) * width], signed);
            let computed = match arith_op {
                ArithmeticOp::Modulo => v % rhs,
                ArithmeticOp::BitAnd => v & rhs,
                _ => unreachable!(),
            };
            if cmp_i128(computed, cmp_op, target) {
                bm.insert(start + i as u32);
            }
        }
        start += count as u32;
    }
    Ok(bm)
}

#[inline]
fn decode_int_le(bytes: &[u8], signed: bool) -> i128 {
    match (bytes.len(), signed) {
        (1, false) => bytes[0] as i128,
        (1, true) => (bytes[0] as i8) as i128,
        (2, false) => u16::from_le_bytes([bytes[0], bytes[1]]) as i128,
        (2, true) => i16::from_le_bytes([bytes[0], bytes[1]]) as i128,
        (4, false) => u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as i128,
        (4, true) => i32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as i128,
        (8, false) => u64::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]) as i128,
        (8, true) => i64::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]) as i128,
        (16, false) => u128::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
        ]) as i128,
        (16, true) => i128::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
        ]),
        _ => 0,
    }
}

#[inline]
pub(super) fn decode_float_le(bytes: &[u8]) -> f64 {
    match bytes.len() {
        4 => f32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as f64,
        8 => f64::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]),
        _ => f64::NAN,
    }
}
