/*!
 * H3 hierarchical hexagonal spatial indexing functions backed by pure-Rust `h3o`:
 * `h3_lat_lng_to_cell`, `h3_cell_to_lat_lng`, `h3_cell_to_parent`,
 * `h3_cell_to_children`, `h3_grid_disk`, `h3_grid_distance`,
 * `h3_resolution`, and `h3_is_valid`.
 */

use std::sync::Arc;

use coordinator_types::{DataType, Result, TupleDef, Value};
use h3o::{CellIndex, LatLng, Resolution};

use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{illegal_argument, is_native_integer, is_numeric};

use super::{GeoBody, add_geo, geo_body, invalid_arg, too_large_array, value_to_f64};

/** Maximum cells emitted by `h3_cell_to_children` or `h3_grid_disk` in one call. */
const MAX_H3_OUTPUT_CELLS: u64 = 1_000_000;

/** Register H3 hexagonal indexing functions. */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    add_geo(
        reg,
        "h3_lat_lng_to_cell",
        Arity::Exact(3),
        build_h3_lat_lng_to_cell,
    );
    add_geo(
        reg,
        "h3_cell_to_lat_lng",
        Arity::Exact(1),
        build_h3_cell_to_lat_lng,
    );
    add_geo(
        reg,
        "h3_cell_to_parent",
        Arity::Exact(2),
        build_h3_cell_to_parent,
    );
    add_geo(
        reg,
        "h3_cell_to_children",
        Arity::Exact(2),
        build_h3_cell_to_children,
    );
    add_geo(reg, "h3_grid_disk", Arity::Exact(2), build_h3_grid_disk);
    add_geo(
        reg,
        "h3_grid_distance",
        Arity::Exact(2),
        build_h3_grid_distance,
    );
    add_geo(reg, "h3_resolution", Arity::Exact(1), build_h3_resolution);
    add_geo(reg, "h3_is_valid", Arity::Exact(1), build_h3_is_valid);
}

/** `h3_lat_lng_to_cell(lat, lng, resolution)` — H3 cell index (`UInt64`) for WGS84 `(lat, lng)` at resolution `0..=15`. */
fn build_h3_lat_lng_to_cell(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    if !is_numeric(&args[0]) {
        return Err(illegal_argument(name, 0, &args[0]));
    }
    if !is_numeric(&args[1]) {
        return Err(illegal_argument(name, 1, &args[1]));
    }
    if !is_native_integer(&args[2]) {
        return Err(illegal_argument(name, 2, &args[2]));
    }
    let lat_ty = args[0].clone();
    let lng_ty = args[1].clone();
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let lat = value_to_f64(&vals[0], &lat_ty, &fname)?;
            let lng = value_to_f64(&vals[1], &lng_ty, &fname)?;
            if !(-90.0..=90.0).contains(&lat) {
                return Err(invalid_arg(
                    &fname,
                    format!("latitude {lat} is out of range [-90, 90]"),
                ));
            }
            if !(-180.0..=180.0).contains(&lng) {
                return Err(invalid_arg(
                    &fname,
                    format!("longitude {lng} is out of range [-180, 180]"),
                ));
            }
            let res = parse_resolution(&vals[2], &fname)?;
            let ll = LatLng::new(lat, lng)
                .map_err(|e| invalid_arg(&fname, format!("invalid coordinates: {e}")))?;
            Ok(Value::UInt64(u64::from(ll.to_cell(res))))
        }),
        DataType::UInt64,
    ))
}

/** `h3_cell_to_lat_lng(cell)` — center `(lat, lng)` in degrees as `Tuple(Float64, Float64)`. */
fn build_h3_cell_to_lat_lng(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    if !is_native_integer(&args[0]) {
        return Err(illegal_argument(name, 0, &args[0]));
    }
    let fname: Box<str> = name.into();
    let ret = DataType::Tuple(Arc::new(TupleDef {
        elements: Box::new([DataType::Float64, DataType::Float64]),
        names: None,
    }));
    Ok((
        geo_body(move |vals| {
            let cell = parse_cell(&vals[0], &fname)?;
            let ll = LatLng::from(cell);
            Ok(Value::Tuple(Box::new([
                Value::Float64(ll.lat()),
                Value::Float64(ll.lng()),
            ])))
        }),
        ret,
    ))
}

/** `h3_cell_to_parent(cell, parent_resolution)` — ancestor H3 cell index (`UInt64`). */
fn build_h3_cell_to_parent(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    if !is_native_integer(&args[0]) {
        return Err(illegal_argument(name, 0, &args[0]));
    }
    if !is_native_integer(&args[1]) {
        return Err(illegal_argument(name, 1, &args[1]));
    }
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let cell = parse_cell(&vals[0], &fname)?;
            let res = parse_resolution(&vals[1], &fname)?;
            let parent = cell.parent(res).ok_or_else(|| {
                invalid_arg(
                    &fname,
                    format!(
                        "parent resolution {} must be <= cell resolution {}",
                        u8::from(res),
                        u8::from(cell.resolution())
                    ),
                )
            })?;
            Ok(Value::UInt64(u64::from(parent)))
        }),
        DataType::UInt64,
    ))
}

/** `h3_cell_to_children(cell, child_resolution)` — descendant H3 cell indexes as `Array(UInt64)`. */
fn build_h3_cell_to_children(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    if !is_native_integer(&args[0]) {
        return Err(illegal_argument(name, 0, &args[0]));
    }
    if !is_native_integer(&args[1]) {
        return Err(illegal_argument(name, 1, &args[1]));
    }
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let cell = parse_cell(&vals[0], &fname)?;
            let res = parse_resolution(&vals[1], &fname)?;
            if res < cell.resolution() {
                return Err(invalid_arg(
                    &fname,
                    format!(
                        "child resolution {} must be >= cell resolution {}",
                        u8::from(res),
                        u8::from(cell.resolution())
                    ),
                ));
            }
            let count = cell.children_count(res);
            if count > MAX_H3_OUTPUT_CELLS {
                return Err(too_large_array(
                    &fname,
                    format!(
                        "children count {count} exceeds maximum allowed size {MAX_H3_OUTPUT_CELLS}"
                    ),
                ));
            }
            let out: Box<[Value]> = cell
                .children(res)
                .map(|c| Value::UInt64(u64::from(c)))
                .collect();
            Ok(Value::Array(out))
        }),
        DataType::array(DataType::UInt64),
    ))
}

/** `h3_grid_disk(cell, k)` — all H3 cells within grid distance `<= k` as `Array(UInt64)`. */
fn build_h3_grid_disk(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    if !is_native_integer(&args[0]) {
        return Err(illegal_argument(name, 0, &args[0]));
    }
    if !is_native_integer(&args[1]) {
        return Err(illegal_argument(name, 1, &args[1]));
    }
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let cell = parse_cell(&vals[0], &fname)?;
            let k_u64 = parse_nonneg_u64(&vals[1], "k", &fname)?;
            let k = u32::try_from(k_u64)
                .map_err(|_| invalid_arg(&fname, format!("k={k_u64} is too large")))?;
            // Compute the upper bound `3 * k * (k + 1) + 1` in u128 so large `u32`
            // radii cannot overflow `u64` inside `h3o::max_grid_disk_size`.
            let k128 = u128::from(k);
            let est = 3u128 * k128 * (k128 + 1) + 1;
            if est > u128::from(MAX_H3_OUTPUT_CELLS) {
                return Err(too_large_array(
                    &fname,
                    format!(
                        "grid disk of radius {k} (up to {est} cells) exceeds maximum allowed size {MAX_H3_OUTPUT_CELLS}"
                    ),
                ));
            }
            let cells: Vec<CellIndex> = cell.grid_disk(k);
            let out: Box<[Value]> = cells
                .into_iter()
                .map(|c| Value::UInt64(u64::from(c)))
                .collect();
            Ok(Value::Array(out))
        }),
        DataType::array(DataType::UInt64),
    ))
}

/** `h3_grid_distance(origin, destination)` — grid distance (`Int64`) between two same-resolution cells. */
fn build_h3_grid_distance(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    if !is_native_integer(&args[0]) {
        return Err(illegal_argument(name, 0, &args[0]));
    }
    if !is_native_integer(&args[1]) {
        return Err(illegal_argument(name, 1, &args[1]));
    }
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let origin = parse_cell(&vals[0], &fname)?;
            let dest = parse_cell(&vals[1], &fname)?;
            let dist = origin
                .grid_distance(dest)
                .map_err(|e| invalid_arg(&fname, format!("cannot compute grid distance: {e}")))?;
            Ok(Value::Int64(i64::from(dist)))
        }),
        DataType::Int64,
    ))
}

/** `h3_resolution(cell)` — H3 resolution (`UInt8`, `0..=15`) of a valid H3 cell index. */
fn build_h3_resolution(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    if !is_native_integer(&args[0]) {
        return Err(illegal_argument(name, 0, &args[0]));
    }
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let cell = parse_cell(&vals[0], &fname)?;
            Ok(Value::UInt64(u64::from(u8::from(cell.resolution()))))
        }),
        DataType::UInt8,
    ))
}

/** `h3_is_valid(cell)` — `1` (`UInt8`) if `cell` is a valid H3 cell index, `0` otherwise. */
fn build_h3_is_valid(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    if !is_native_integer(&args[0]) {
        return Err(illegal_argument(name, 0, &args[0]));
    }
    Ok((
        geo_body(move |vals| {
            let valid = match &vals[0] {
                Value::UInt64(n) => CellIndex::try_from(*n).is_ok(),
                Value::Int64(n) => u64::try_from(*n).is_ok_and(|u| CellIndex::try_from(u).is_ok()),
                _ => false,
            };
            Ok(Value::UInt64(u64::from(valid)))
        }),
        DataType::UInt8,
    ))
}

fn parse_nonneg_u64(val: &Value, label: &str, name: &str) -> Result<u64> {
    match val {
        Value::UInt64(n) => Ok(*n),
        Value::Int64(n) => u64::try_from(*n)
            .map_err(|_| invalid_arg(name, format!("{label} must be non-negative, got {n}"))),
        _ => Err(invalid_arg(name, format!("expected integer for {label}"))),
    }
}

fn parse_cell(val: &Value, name: &str) -> Result<CellIndex> {
    let raw = parse_nonneg_u64(val, "H3 cell index", name)?;
    CellIndex::try_from(raw)
        .map_err(|e| invalid_arg(name, format!("invalid H3 cell index {raw:#x}: {e}")))
}

fn parse_resolution(val: &Value, name: &str) -> Result<Resolution> {
    let raw = parse_nonneg_u64(val, "H3 resolution", name)?;
    let byte = u8::try_from(raw)
        .map_err(|_| invalid_arg(name, format!("H3 resolution {raw} is out of range 0..=15")))?;
    Resolution::try_from(byte)
        .map_err(|_| invalid_arg(name, format!("H3 resolution {raw} is out of range 0..=15")))
}
