/*!
 * Topological and geometric predicates:
 * `point_in_polygon`, `point_in_ellipses`, `st_contains`, `st_within`,
 * `st_intersects`, `st_disjoint`, `st_touches`, `st_is_valid`, and `st_is_empty`.
 */

use coordinator_types::{DataType, Result, Value};
use geo::{Covers, Geometry, HasDimensions, Intersects, Polygon, Relate, Validation};

use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{illegal_argument, is_numeric};

use super::convert::{GeoInputShape, decode_linestring};
use super::{GeoBody, add_geo, geo_body, invalid_arg, value_to_f64, wrong_arity};

/** Register geospatial topological and validity predicates. */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    add_geo(
        reg,
        "point_in_polygon",
        Arity::AtLeast(2),
        build_point_in_polygon,
    );
    add_geo(
        reg,
        "point_in_ellipses",
        Arity::AtLeast(6),
        build_point_in_ellipses,
    );
    add_geo(reg, "st_contains", Arity::Exact(2), build_st_contains);
    add_geo(reg, "st_within", Arity::Exact(2), build_st_within);
    add_geo(reg, "st_intersects", Arity::Exact(2), build_st_intersects);
    add_geo(reg, "st_disjoint", Arity::Exact(2), build_st_disjoint);
    add_geo(reg, "st_touches", Arity::Exact(2), build_st_touches);
    add_geo(reg, "st_is_valid", Arity::Exact(1), build_st_is_valid);
    add_geo(reg, "st_is_empty", Arity::Exact(1), build_st_is_empty);
}

/**
 * `point_in_polygon(point, polygon)` or `point_in_polygon(point, outer_ring, hole1, ...)`.
 *
 * Returns `1` (`UInt8`) when `point` lies in the interior or on the boundary of the
 * polygon (and not strictly inside a hole), `0` otherwise.
 */
fn build_point_in_polygon(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let pt_shape = GeoInputShape::point_or_geometry(&args[0], name, 0)?;
    let fname: Box<str> = name.into();

    if args.len() == 2 {
        let poly_shape = GeoInputShape::polygonal(&args[1], name, 1)?;
        return Ok((
            geo_body(move |vals| {
                let pt = pt_shape.to_point(&vals[0], &fname)?;
                let mp = poly_shape.to_multipolygon(&vals[1], &fname)?;
                let covered = !mp.0.is_empty() && Geometry::MultiPolygon(mp).covers(&pt);
                Ok(Value::UInt64(u64::from(covered)))
            }),
            DataType::UInt8,
        ));
    }

    // 3+ arguments: (point, outer_ring, hole_ring_1, ...).
    let mut ring_types = Vec::with_capacity(args.len() - 1);
    for (i, ty) in args[1..].iter().enumerate() {
        ring_types.push(GeoInputShape::ring(ty, name, i + 1)?);
    }
    Ok((
        geo_body(move |vals| {
            let pt = pt_shape.to_point(&vals[0], &fname)?;
            let exterior = decode_linestring(&vals[1], &ring_types[0].0, &ring_types[0].1, &fname)?;
            if exterior.0.is_empty() {
                return Ok(Value::UInt64(0));
            }
            let mut interiors = Vec::with_capacity(ring_types.len() - 1);
            for (val, (tx, ty)) in vals[2..].iter().zip(ring_types[1..].iter()) {
                let hole = decode_linestring(val, tx, ty, &fname)?;
                if !hole.0.is_empty() {
                    interiors.push(hole);
                }
            }
            let poly = Polygon::new(exterior, interiors);
            let covered = Geometry::Polygon(poly).covers(&pt);
            Ok(Value::UInt64(u64::from(covered)))
        }),
        DataType::UInt8,
    ))
}

/**
 * `point_in_ellipses(x, y, x0, y0, a0, b0[, x1, y1, a1, b1, ...])`.
 *
 * Returns `1` (`UInt8`) if `(x, y)` lies inside or on the boundary of at least one
 * axis-aligned ellipse `((x - xi) / ai)^2 + ((y - yi) / bi)^2 <= 1`, `0` otherwise.
 *
 * # Errors
 *
 * * `WRONG_ARGUMENT_COUNT` when the argument count is not `2 + 4 * k` (`k >= 1`).
 * * `INVALID_ARGUMENT` when any semi-axis `ai` or `bi` is negative or non-finite.
 */
fn build_point_in_ellipses(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    if args.len() < 6 || !(args.len() - 2).is_multiple_of(4) {
        return Err(wrong_arity(
            name,
            "expected 2 + 4*k arguments (x, y, x0, y0, a0, b0, ...)",
        ));
    }
    for (i, ty) in args.iter().enumerate() {
        if !is_numeric(ty) {
            return Err(illegal_argument(name, i, ty));
        }
    }
    let types: Box<[DataType]> = args.to_vec().into_boxed_slice();
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let x = value_to_f64(&vals[0], &types[0], &fname)?;
            let y = value_to_f64(&vals[1], &types[1], &fname)?;
            let mut idx = 2;
            while idx < vals.len() {
                let cx = value_to_f64(&vals[idx], &types[idx], &fname)?;
                let cy = value_to_f64(&vals[idx + 1], &types[idx + 1], &fname)?;
                let a = value_to_f64(&vals[idx + 2], &types[idx + 2], &fname)?;
                let b = value_to_f64(&vals[idx + 3], &types[idx + 3], &fname)?;
                if a < 0.0 || b < 0.0 {
                    return Err(invalid_arg(
                        &fname,
                        "ellipse semi-axes must be non-negative",
                    ));
                }
                let inside = match (a == 0.0, b == 0.0) {
                    (true, true) => x == cx && y == cy,
                    (true, false) => x == cx && (y - cy).abs() <= b,
                    (false, true) => y == cy && (x - cx).abs() <= a,
                    (false, false) => {
                        let dx = (x - cx) / a;
                        let dy = (y - cy) / b;
                        dx * dx + dy * dy <= 1.0
                    }
                };
                if inside {
                    return Ok(Value::UInt64(1));
                }
                idx += 4;
            }
            Ok(Value::UInt64(0))
        }),
        DataType::UInt8,
    ))
}

#[derive(Clone, Copy)]
enum RelationOp {
    Contains,
    Within,
    Intersects,
    Disjoint,
    Touches,
}

fn build_st_contains(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    build_binary_relation(name, args, RelationOp::Contains)
}

fn build_st_within(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    build_binary_relation(name, args, RelationOp::Within)
}

fn build_st_intersects(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    build_binary_relation(name, args, RelationOp::Intersects)
}

fn build_st_disjoint(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    build_binary_relation(name, args, RelationOp::Disjoint)
}

fn build_st_touches(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    build_binary_relation(name, args, RelationOp::Touches)
}

fn build_binary_relation(
    name: &str,
    args: &[DataType],
    op: RelationOp,
) -> Result<(GeoBody, DataType)> {
    let s1 = GeoInputShape::from_type(&args[0], false, name, 0)?;
    let s2 = GeoInputShape::from_type(&args[1], false, name, 1)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let (_, g1) = s1.to_geo(&vals[0], &fname)?;
            let (_, g2) = s2.to_geo(&vals[1], &fname)?;
            if g1.is_empty() || g2.is_empty() {
                let res = matches!(op, RelationOp::Disjoint);
                return Ok(Value::UInt64(u64::from(res)));
            }
            let res = match op {
                RelationOp::Contains => g1.relate(&g2).is_contains(),
                RelationOp::Within => g1.relate(&g2).is_within(),
                RelationOp::Intersects => g1.intersects(&g2),
                RelationOp::Disjoint => !g1.intersects(&g2),
                RelationOp::Touches => g1.relate(&g2).is_touches(),
            };
            Ok(Value::UInt64(u64::from(res)))
        }),
        DataType::UInt8,
    ))
}

/** `st_is_valid(g)` — `1` if `g` is a topologically valid OGC geometry, `0` otherwise. */
fn build_st_is_valid(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let shape = GeoInputShape::from_type(&args[0], false, name, 0)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let (_, g) = shape.to_geo(&vals[0], &fname)?;
            Ok(Value::UInt64(u64::from(g.is_valid())))
        }),
        DataType::UInt8,
    ))
}

/** `st_is_empty(g)` — `1` if `g` contains no coordinates, `0` otherwise. */
fn build_st_is_empty(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let shape = GeoInputShape::from_type(&args[0], false, name, 0)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let (_, g) = shape.to_geo(&vals[0], &fname)?;
            Ok(Value::UInt64(u64::from(g.is_empty())))
        }),
        DataType::UInt8,
    ))
}
