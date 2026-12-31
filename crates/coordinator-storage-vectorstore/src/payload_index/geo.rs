/*!
 * Geospatial radius (`great_circle_distance` / `geo_distance`) and `point_in_polygon`
 * inline filters using zero-I/O `BinnedFloat` bounding-box pruning plus exact verification.
 */

use std::sync::Arc;

use coordinator_expr::{EvalExpr, FnContext, ScalarKernel};
use coordinator_types::{ComparisonOp, Result, Value};
use roaring::RoaringBitmap;

use super::fixed_scan::decode_float_le;
use super::helpers::{all_docs, extract_column, extract_literal, union_bitmaps, value_to_f64};
use super::scalar::eval_range;
use super::{ColumnPayloadIndex, SegmentFilterSource};

/** Pure `FnContext` stub for invoking deterministic geospatial distance kernels. */
struct PureGeoCtx;

impl FnContext for PureGeoCtx {
    fn now_unix_millis(&self) -> i64 {
        0
    }
    fn random_i64(&mut self) -> i64 {
        0
    }
    fn fill_random(&mut self, buf: &mut [u8]) {
        buf.fill(0);
    }
}

type GeoDistanceCall<'a> = (
    &'a Arc<dyn ScalarKernel>,
    usize,
    usize,
    f64,
    f64,
    &'a Value,
    &'a Value,
    bool,
);

/** Match `great_circle_distance(lon, lat, q_lon, q_lat)` or `geo_distance(...)` (either order). */
pub(super) fn extract_geo_distance_call(expr: &EvalExpr) -> Option<GeoDistanceCall<'_>> {
    let EvalExpr::Func { kernel, args, .. } = expr else {
        return None;
    };
    if args.len() != 4 {
        return None;
    }
    let (name, _, _) = kernel.signature()?;
    if !matches!(name, "great_circle_distance" | "geo_distance") {
        return None;
    }
    if let (Some(lon_col), Some(lat_col), Some(q_lon_val), Some(q_lat_val)) = (
        extract_column(&args[0]),
        extract_column(&args[1]),
        extract_literal(&args[2]),
        extract_literal(&args[3]),
    ) {
        let q_lon = value_to_f64(q_lon_val)?;
        let q_lat = value_to_f64(q_lat_val)?;
        if q_lon.is_finite()
            && (-180.0..=180.0).contains(&q_lon)
            && q_lat.is_finite()
            && (-90.0..=90.0).contains(&q_lat)
        {
            return Some((
                kernel, lon_col, lat_col, q_lon, q_lat, q_lon_val, q_lat_val, false,
            ));
        }
    }
    if let (Some(q_lon_val), Some(q_lat_val), Some(lon_col), Some(lat_col)) = (
        extract_literal(&args[0]),
        extract_literal(&args[1]),
        extract_column(&args[2]),
        extract_column(&args[3]),
    ) {
        let q_lon = value_to_f64(q_lon_val)?;
        let q_lat = value_to_f64(q_lat_val)?;
        if q_lon.is_finite()
            && (-180.0..=180.0).contains(&q_lon)
            && q_lat.is_finite()
            && (-90.0..=90.0).contains(&q_lat)
        {
            return Some((
                kernel, lon_col, lat_col, q_lon, q_lat, q_lon_val, q_lat_val, true,
            ));
        }
    }
    None
}

pub(super) fn pidx_float_bounds(pidx: &ColumnPayloadIndex) -> Option<(f64, f64)> {
    match pidx {
        ColumnPayloadIndex::BinnedFloat { min, max, .. }
        | ColumnPayloadIndex::NumericMetaFloat { min, max, .. } => Some((*min, *max)),
        _ => None,
    }
}

/**
 * Zero-I/O coarse candidate superset for `[lo, hi]` over a `BinnedFloat` index: unions every
 * bucket whose `[bmin, bmax]` overlaps `[lo, hi]` without touching disk for boundary bins.
 * Falls back to exact `eval_range` for `NumericMetaFloat`.
 */
fn coarse_float_range(
    source: &dyn SegmentFilterSource,
    col: usize,
    pidx: &ColumnPayloadIndex,
    lo: f64,
    hi: f64,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    if let ColumnPayloadIndex::BinnedFloat {
        min,
        max,
        bucket_mins,
        bucket_maxs,
        offsets,
        blobs,
        nulls,
    } = pidx
    {
        if lo.is_nan() || hi.is_nan() || lo > hi || hi < *min || lo > *max {
            return Ok(Some(RoaringBitmap::new()));
        }
        if lo <= *min && hi >= *max {
            let mut out = match restrict {
                Some(r) => r.clone(),
                None => all_docs(source.row_count()),
            };
            if !nulls.is_empty() {
                out -= nulls;
            }
            return Ok(Some(out));
        }
        let mut parts = Vec::new();
        for b in 0..bucket_mins.len() {
            if bucket_maxs[b] < lo || bucket_mins[b] > hi {
                continue;
            }
            parts.push(ColumnPayloadIndex::decode_blob(offsets, blobs, b));
        }
        let mut out = union_bitmaps(parts);
        if let Some(r) = restrict {
            out &= r;
        }
        if !nulls.is_empty() {
            out -= nulls;
        }
        return Ok(Some(out));
    }
    eval_range(
        source,
        col,
        &Value::Float64(lo),
        true,
        &Value::Float64(hi),
        true,
        restrict,
    )
}

/**
 * Exact inline geo-radius filter using zero-I/O coarse bounding-box intersection over the
 * `BinnedFloat` indexes on `(lat, lon)`, followed by one bulk read and exact distance
 * verification through the bound SQL `ScalarKernel` (`great_circle_distance` / `geo_distance`).
 */
#[allow(clippy::too_many_arguments)]
pub(super) fn eval_geo_radius_compare(
    source: &dyn SegmentFilterSource,
    kernel: &Arc<dyn ScalarKernel>,
    lon_col: usize,
    lat_col: usize,
    q_lon: f64,
    q_lat: f64,
    q_lon_val: &Value,
    q_lat_val: &Value,
    swapped: bool,
    op: ComparisonOp,
    radius: f64,
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    let Some((lon_seg_col, lon_meta)) = source.column_meta(lon_col) else {
        return Ok(None);
    };
    let Some((lat_seg_col, lat_meta)) = source.column_meta(lat_col) else {
        return Ok(None);
    };
    if lon_meta.data_type.is_nullable() || lat_meta.data_type.is_nullable() {
        return Ok(None);
    }
    let Some(lon_pidx) = source.payload_index(lon_seg_col)? else {
        return Ok(None);
    };
    let Some(lat_pidx) = source.payload_index(lat_seg_col)? else {
        return Ok(None);
    };
    let (Some((lon_min, lon_max)), Some((lat_min, lat_max))) =
        (pidx_float_bounds(lon_pidx), pidx_float_bounds(lat_pidx))
    else {
        return Ok(None);
    };
    // Preserve exact SQL coordinate-validation error codes if any row is out of range.
    if lon_min < -180.0 || lon_max > 180.0 || lat_min < -90.0 || lat_max > 90.0 {
        return Ok(None);
    }
    if radius < 0.0 || (radius == 0.0 && op == ComparisonOp::Less) {
        return Ok(Some(RoaringBitmap::new()));
    }

    // Earth minimum meridional radius of curvature is ~6_335_439 m (~110_574 m/deg).
    // 110_000 m/deg + 1e-6 deg guarantees zero false negatives for both Haversine & WGS84.
    let d_lat = (radius / 110_000.0) + 1e-6;
    let lat_lo = (q_lat - d_lat).max(-90.0);
    let lat_hi = (q_lat + d_lat).min(90.0);
    let Some(lat_bm) = coarse_float_range(source, lat_col, lat_pidx, lat_lo, lat_hi, restrict)?
    else {
        return Ok(None);
    };
    if lat_bm.is_empty() {
        return Ok(Some(RoaringBitmap::new()));
    }

    let mut exact_lon_box: Option<(f64, f64)> = None;
    let candidates = if lat_lo > -89.5 && lat_hi < 89.5 {
        let max_abs_lat = lat_lo.abs().max(lat_hi.abs());
        let cos_lat = max_abs_lat.to_radians().cos().max(1e-4);
        let d_lon = (radius / (110_000.0 * cos_lat)) + 1e-6;
        if d_lon >= 180.0 {
            lat_bm
        } else {
            let lon_lo = q_lon - d_lon;
            let lon_hi = q_lon + d_lon;
            if lon_lo >= -180.0 && lon_hi <= 180.0 {
                exact_lon_box = Some((lon_lo, lon_hi));
                let Some(lon_bm) =
                    coarse_float_range(source, lon_col, lon_pidx, lon_lo, lon_hi, Some(&lat_bm))?
                else {
                    return Ok(None);
                };
                lat_bm & lon_bm
            } else {
                // Antimeridian wrap: union `[wrap_lo, 180]` and `[-180, wrap_hi]`.
                let (a_lo, a_hi, b_lo, b_hi) = if lon_lo < -180.0 {
                    (lon_lo + 360.0, 180.0, -180.0, lon_hi)
                } else {
                    (lon_lo, 180.0, -180.0, lon_hi - 360.0)
                };
                let Some(bm_a) =
                    coarse_float_range(source, lon_col, lon_pidx, a_lo, a_hi, Some(&lat_bm))?
                else {
                    return Ok(None);
                };
                let Some(bm_b) =
                    coarse_float_range(source, lon_col, lon_pidx, b_lo, b_hi, Some(&lat_bm))?
                else {
                    return Ok(None);
                };
                lat_bm & (bm_a | bm_b)
            }
        }
    } else {
        lat_bm
    };

    if candidates.is_empty() {
        return Ok(Some(RoaringBitmap::new()));
    }

    let lon_open = source.open_column(lon_seg_col)?;
    let lat_open = source.open_column(lat_seg_col)?;
    let (Some((lon_file, lon_w, _)), Some((lat_file, lat_w, _))) =
        (lon_open.fixed_file(), lat_open.fixed_file())
    else {
        return Ok(None);
    };

    let (Some(min_doc), Some(max_doc)) = (candidates.min(), candidates.max()) else {
        return Ok(Some(RoaringBitmap::new()));
    };
    let span_rows = (max_doc - min_doc + 1) as usize;
    let lon_span = span_rows.saturating_mul(lon_w);
    let lat_span = span_rows.saturating_mul(lat_w);
    let use_bulk = candidates.len() >= 16
        && lon_span <= (candidates.len() as usize).saturating_mul(512)
        && lat_span <= (candidates.len() as usize).saturating_mul(512)
        && lon_span <= (2 << 20)
        && lat_span <= (2 << 20);

    let mut out = RoaringBitmap::new();
    let mut ctx = PureGeoCtx;
    let mut check_dist = |doc: u32, lon: f64, lat: f64| -> Result<()> {
        if lat < lat_lo || lat > lat_hi {
            return Ok(());
        }
        if let Some((llo, lhi)) = exact_lon_box
            && (lon < llo || lon > lhi)
        {
            return Ok(());
        }
        let args = if swapped {
            [
                q_lon_val.clone(),
                q_lat_val.clone(),
                Value::Float64(lon),
                Value::Float64(lat),
            ]
        } else {
            [
                Value::Float64(lon),
                Value::Float64(lat),
                q_lon_val.clone(),
                q_lat_val.clone(),
            ]
        };
        let Value::Float64(dist) = kernel.call(&args, &mut ctx)? else {
            return Ok(());
        };
        let matched = match op {
            ComparisonOp::Less => dist < radius,
            ComparisonOp::LessOrEquals => dist <= radius,
            _ => false,
        };
        if matched {
            out.insert(doc);
        }
        Ok(())
    };

    if use_bulk {
        let mut lon_buf = vec![0u8; lon_span];
        let mut lat_buf = vec![0u8; lat_span];
        lon_file.read_exact_at(&mut lon_buf, u64::from(min_doc) * (lon_w as u64))?;
        lat_file.read_exact_at(&mut lat_buf, u64::from(min_doc) * (lat_w as u64))?;
        for doc in candidates.iter() {
            let rel = (doc - min_doc) as usize;
            let lon = decode_float_le(&lon_buf[rel * lon_w..(rel + 1) * lon_w]);
            let lat = decode_float_le(&lat_buf[rel * lat_w..(rel + 1) * lat_w]);
            check_dist(doc, lon, lat)?;
        }
    } else {
        let mut lon_b = [0u8; 8];
        let mut lat_b = [0u8; 8];
        for doc in candidates.iter() {
            lon_file.read_exact_at(&mut lon_b[..lon_w], u64::from(doc) * (lon_w as u64))?;
            lat_file.read_exact_at(&mut lat_b[..lat_w], u64::from(doc) * (lat_w as u64))?;
            let lon = decode_float_le(&lon_b[..lon_w]);
            let lat = decode_float_le(&lat_b[..lat_w]);
            check_dist(doc, lon, lat)?;
        }
    }
    Ok(Some(out))
}

type PointInPolygonCall<'a> = (
    &'a Arc<dyn ScalarKernel>,
    usize,
    usize,
    (f64, f64, f64, f64),
    Vec<Value>,
);

fn extract_point_pair_cols(expr: &EvalExpr) -> Option<(usize, usize)> {
    match expr {
        EvalExpr::Tuple(items) if items.len() == 2 => {
            Some((extract_column(&items[0])?, extract_column(&items[1])?))
        }
        EvalExpr::Cast { operand, .. } => extract_point_pair_cols(operand),
        EvalExpr::Func { kernel, args, .. }
            if args.len() == 2
                && kernel
                    .signature()
                    .is_some_and(|(name, _, _)| name == "tuple") =>
        {
            Some((extract_column(&args[0])?, extract_column(&args[1])?))
        }
        _ => None,
    }
}

fn extract_const_geo_value(expr: &EvalExpr) -> Option<Value> {
    match expr {
        EvalExpr::Literal(v) => Some(v.clone()),
        EvalExpr::Tuple(items) => {
            let vals: Option<Vec<Value>> = items.iter().map(extract_const_geo_value).collect();
            Some(Value::Tuple(vals?.into_boxed_slice()))
        }
        EvalExpr::Array(items) => {
            let vals: Option<Vec<Value>> = items.iter().map(extract_const_geo_value).collect();
            Some(Value::Array(vals?.into_boxed_slice()))
        }
        _ => None,
    }
}

fn collect_geo_bbox(val: &Value, bbox: &mut (f64, f64, f64, f64), count: &mut usize) -> bool {
    match val {
        Value::Tuple(pair) if pair.len() == 2 => {
            let (Some(x), Some(y)) = (value_to_f64(&pair[0]), value_to_f64(&pair[1])) else {
                return false;
            };
            if !x.is_finite() || !y.is_finite() {
                return false;
            }
            bbox.0 = bbox.0.min(x);
            bbox.1 = bbox.1.max(x);
            bbox.2 = bbox.2.min(y);
            bbox.3 = bbox.3.max(y);
            *count += 1;
            true
        }
        Value::Array(items) => items.iter().all(|item| collect_geo_bbox(item, bbox, count)),
        _ => false,
    }
}

/** Match `point_in_polygon((lon_col, lat_col), literal_polygon, [literal_holes...])`. */
pub(super) fn extract_point_in_polygon_call(expr: &EvalExpr) -> Option<PointInPolygonCall<'_>> {
    let EvalExpr::Func { kernel, args, .. } = expr else {
        return None;
    };
    if args.len() < 2
        || !kernel
            .signature()
            .is_some_and(|(name, _, _)| name == "point_in_polygon")
    {
        return None;
    }
    let (lon_col, lat_col) = extract_point_pair_cols(&args[0])?;
    let mut poly_args = Vec::with_capacity(args.len() - 1);
    for a in &args[1..] {
        poly_args.push(extract_const_geo_value(a)?);
    }
    let mut bbox = (
        f64::INFINITY,
        f64::NEG_INFINITY,
        f64::INFINITY,
        f64::NEG_INFINITY,
    );
    let mut count = 0usize;
    if !collect_geo_bbox(&poly_args[0], &mut bbox, &mut count) || count < 3 {
        return None;
    }
    Some((kernel, lon_col, lat_col, bbox, poly_args))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn eval_point_in_polygon(
    source: &dyn SegmentFilterSource,
    kernel: &Arc<dyn ScalarKernel>,
    lon_col: usize,
    lat_col: usize,
    bbox: (f64, f64, f64, f64),
    poly_args: &[Value],
    restrict: Option<&RoaringBitmap>,
) -> Result<Option<RoaringBitmap>> {
    let (min_lon, max_lon, min_lat, max_lat) = bbox;
    let Some((lon_seg_col, lon_meta)) = source.column_meta(lon_col) else {
        return Ok(None);
    };
    let Some((lat_seg_col, lat_meta)) = source.column_meta(lat_col) else {
        return Ok(None);
    };
    if lon_meta.data_type.is_nullable() || lat_meta.data_type.is_nullable() {
        return Ok(None);
    }
    let Some(lon_pidx) = source.payload_index(lon_seg_col)? else {
        return Ok(None);
    };
    let Some(lat_pidx) = source.payload_index(lat_seg_col)? else {
        return Ok(None);
    };
    let Some(lat_bm) = coarse_float_range(source, lat_col, lat_pidx, min_lat, max_lat, restrict)?
    else {
        return Ok(None);
    };
    if lat_bm.is_empty() {
        return Ok(Some(RoaringBitmap::new()));
    }
    let Some(lon_bm) =
        coarse_float_range(source, lon_col, lon_pidx, min_lon, max_lon, Some(&lat_bm))?
    else {
        return Ok(None);
    };
    let candidates = lat_bm & lon_bm;
    if candidates.is_empty() {
        return Ok(Some(RoaringBitmap::new()));
    }

    let lon_open = source.open_column(lon_seg_col)?;
    let lat_open = source.open_column(lat_seg_col)?;
    let (Some((lon_file, lon_w, _)), Some((lat_file, lat_w, _))) =
        (lon_open.fixed_file(), lat_open.fixed_file())
    else {
        return Ok(None);
    };

    let (Some(min_doc), Some(max_doc)) = (candidates.min(), candidates.max()) else {
        return Ok(Some(RoaringBitmap::new()));
    };
    let span_rows = (max_doc - min_doc + 1) as usize;
    let lon_span = span_rows.saturating_mul(lon_w);
    let lat_span = span_rows.saturating_mul(lat_w);
    let use_bulk = candidates.len() >= 16
        && lon_span <= (candidates.len() as usize).saturating_mul(512)
        && lat_span <= (candidates.len() as usize).saturating_mul(512)
        && lon_span <= (2 << 20)
        && lat_span <= (2 << 20);

    let mut out = RoaringBitmap::new();
    let mut ctx = PureGeoCtx;
    let mut call_args = Vec::with_capacity(1 + poly_args.len());
    call_args.push(Value::Null);
    call_args.extend(poly_args.iter().cloned());

    let mut check_point = |doc: u32, lon: f64, lat: f64| -> Result<()> {
        if lon < min_lon || lon > max_lon || lat < min_lat || lat > max_lat {
            return Ok(());
        }
        call_args[0] = Value::Tuple(Box::new([Value::Float64(lon), Value::Float64(lat)]));
        let res = kernel.call(&call_args, &mut ctx)?;
        if coordinator_types::truth(&res) == Some(true) {
            out.insert(doc);
        }
        Ok(())
    };

    if use_bulk {
        let mut lon_buf = vec![0u8; lon_span];
        let mut lat_buf = vec![0u8; lat_span];
        lon_file.read_exact_at(&mut lon_buf, u64::from(min_doc) * (lon_w as u64))?;
        lat_file.read_exact_at(&mut lat_buf, u64::from(min_doc) * (lat_w as u64))?;
        for doc in candidates.iter() {
            let rel = (doc - min_doc) as usize;
            let lon = decode_float_le(&lon_buf[rel * lon_w..(rel + 1) * lon_w]);
            let lat = decode_float_le(&lat_buf[rel * lat_w..(rel + 1) * lat_w]);
            check_point(doc, lon, lat)?;
        }
    } else {
        let mut lon_b = [0u8; 8];
        let mut lat_b = [0u8; 8];
        for doc in candidates.iter() {
            lon_file.read_exact_at(&mut lon_b[..lon_w], u64::from(doc) * (lon_w as u64))?;
            lat_file.read_exact_at(&mut lat_b[..lat_w], u64::from(doc) * (lat_w as u64))?;
            let lon = decode_float_le(&lon_b[..lon_w]);
            let lat = decode_float_le(&lat_b[..lat_w]);
            check_point(doc, lon, lat)?;
        }
    }
    Ok(Some(out))
}
