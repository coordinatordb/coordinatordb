/*!
 * Constructive geometry operations and accessors:
 * `st_x`, `st_y`, `st_centroid`, `st_envelope`, `st_convex_hull`,
 * `polygon_convex_hull`, `st_intersection`, `polygons_intersection`,
 * `st_union`, `polygons_union`, `st_difference`, `st_simplify`,
 * `st_num_points`, and `st_geometry_type`.
 */

use std::sync::Arc;

use coordinator_types::{DataType, GeoKind, Result, Value};
use geo::line_intersection::{LineIntersection, line_intersection};
use geo::{
    BooleanOps, BoundingRect, Centroid, ConvexHull, CoordsIter, Geometry, HasDimensions,
    Intersects, LineString, LinesIter, MultiLineString, MultiPoint, MultiPolygon, Point, Polygon,
    Simplify,
};

use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{illegal_argument, is_numeric};

use super::convert::{
    GeoInputShape, count_value_points, geo_to_geometry_value, linestring_to_value,
    multilinestring_to_value, multipoint_to_value, multipolygon_to_geometry_value,
    multipolygon_to_value, point_to_value, polygon_to_value, wrap_geometry,
};
use super::{GeoBody, add_geo, geo_body, invalid_arg, value_to_f64};

/** Register constructive geometry and accessor functions. */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    add_geo(reg, "st_x", Arity::Exact(1), build_st_x);
    add_geo(reg, "st_y", Arity::Exact(1), build_st_y);
    add_geo(reg, "st_centroid", Arity::Exact(1), build_st_centroid);
    add_geo(reg, "st_envelope", Arity::Exact(1), build_st_envelope);
    add_geo(reg, "st_convex_hull", Arity::Exact(1), build_st_convex_hull);
    add_geo(
        reg,
        "polygon_convex_hull",
        Arity::Exact(1),
        build_polygon_convex_hull,
    );
    add_geo(
        reg,
        "st_intersection",
        Arity::Exact(2),
        build_st_intersection,
    );
    add_geo(
        reg,
        "polygons_intersection",
        Arity::Exact(2),
        build_polygons_intersection,
    );
    add_geo(reg, "st_union", Arity::Exact(2), build_st_union);
    add_geo(reg, "polygons_union", Arity::Exact(2), build_polygons_union);
    add_geo(reg, "st_difference", Arity::Exact(2), build_st_difference);
    add_geo(reg, "st_simplify", Arity::Exact(2), build_st_simplify);
    add_geo(reg, "st_num_points", Arity::Exact(1), build_st_num_points);
    add_geo(
        reg,
        "st_geometry_type",
        Arity::Exact(1),
        build_st_geometry_type,
    );
}

/** `st_x(point)` — X (longitude) coordinate of a `Point`, 2-tuple, or `Geometry` holding a `Point`. */
fn build_st_x(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let shape = GeoInputShape::point_or_geometry(&args[0], name, 0)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let p = shape.to_point(&vals[0], &fname)?;
            Ok(Value::Float64(p.x()))
        }),
        DataType::Float64,
    ))
}

/** `st_y(point)` — Y (latitude) coordinate of a `Point`, 2-tuple, or `Geometry` holding a `Point`. */
fn build_st_y(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let shape = GeoInputShape::point_or_geometry(&args[0], name, 0)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let p = shape.to_point(&vals[0], &fname)?;
            Ok(Value::Float64(p.y()))
        }),
        DataType::Float64,
    ))
}

/**
 * `st_centroid(g)` — geometric center of `g`.
 *
 * Returns `Point` when `g` is statically a non-empty `Point` (or 2-tuple), and
 * `Nullable(Point)` otherwise so empty geometries cleanly yield `NULL`.
 */
fn build_st_centroid(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let shape = GeoInputShape::from_type(&args[0], false, name, 0)?;
    let always_point = matches!(shape, GeoInputShape::Point(..));
    let fname: Box<str> = name.into();
    let ret = if always_point {
        DataType::Geo(GeoKind::Point)
    } else {
        DataType::Nullable(Arc::new(DataType::Geo(GeoKind::Point)))
    };
    Ok((
        geo_body(move |vals| {
            let (_, g) = shape.to_geo(&vals[0], &fname)?;
            match g.centroid() {
                Some(p) => Ok(point_to_value(p)),
                None => Ok(Value::Null),
            }
        }),
        ret,
    ))
}

/**
 * `st_envelope(g)` — axis-aligned bounding box of `g` as `Geometry`.
 *
 * Returns a `Polygon` for 2D bounds, a `LineString` for 1D axis-aligned bounds, a
 * `Point` for 0D bounds, or an empty `Polygon` for empty geometries.
 */
fn build_st_envelope(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let shape = GeoInputShape::from_type(&args[0], false, name, 0)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let (_, g) = shape.to_geo(&vals[0], &fname)?;
            let Some(rect) = g.bounding_rect() else {
                return Ok(wrap_geometry(
                    GeoKind::Polygon,
                    polygon_to_value(&Polygon::empty()),
                ));
            };
            let min = rect.min();
            let max = rect.max();
            if min == max {
                return Ok(wrap_geometry(
                    GeoKind::Point,
                    point_to_value(Point::from(min)),
                ));
            }
            if min.x == max.x || min.y == max.y {
                let ls = LineString::new(vec![min, max]);
                return Ok(wrap_geometry(GeoKind::LineString, linestring_to_value(&ls)));
            }
            let poly = rect.to_polygon();
            Ok(wrap_geometry(GeoKind::Polygon, polygon_to_value(&poly)))
        }),
        DataType::Geo(GeoKind::Geometry),
    ))
}

/**
 * `st_convex_hull(g)` — convex hull of `g` as `Geometry` (`Point`, `LineString`, or
 * `Polygon`, or empty `Polygon` when `g` is empty).
 */
fn build_st_convex_hull(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let shape = GeoInputShape::from_type(&args[0], false, name, 0)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let (_, g) = shape.to_geo(&vals[0], &fname)?;
            if g.is_empty() {
                return Ok(wrap_geometry(
                    GeoKind::Polygon,
                    polygon_to_value(&Polygon::empty()),
                ));
            }
            let hull = g.convex_hull();
            let coords = &hull.exterior().0;
            // geo's ConvexHull returns a closed LineString; inspect distinct vertices.
            let unique_len = if coords.len() >= 2 && coords.first() == coords.last() {
                coords.len() - 1
            } else {
                coords.len()
            };
            let val = match unique_len {
                0 => wrap_geometry(GeoKind::Polygon, polygon_to_value(&Polygon::empty())),
                1 => wrap_geometry(GeoKind::Point, point_to_value(Point::from(coords[0]))),
                2 => {
                    let ls = LineString::new(vec![coords[0], coords[1]]);
                    wrap_geometry(GeoKind::LineString, linestring_to_value(&ls))
                }
                _ => wrap_geometry(GeoKind::Polygon, polygon_to_value(&hull)),
            };
            Ok(val)
        }),
        DataType::Geo(GeoKind::Geometry),
    ))
}

/** `polygon_convex_hull(g)` — convex hull as `Polygon` (empty `[]` if fewer than 3 non-collinear points). */
fn build_polygon_convex_hull(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let shape = GeoInputShape::from_type(&args[0], true, name, 0)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let (_, g) = shape.to_geo(&vals[0], &fname)?;
            if g.is_empty() {
                return Ok(polygon_to_value(&Polygon::empty()));
            }
            let hull = g.convex_hull();
            let coords = &hull.exterior().0;
            let unique_len = if coords.len() >= 2 && coords.first() == coords.last() {
                coords.len() - 1
            } else {
                coords.len()
            };
            if unique_len < 3 {
                Ok(polygon_to_value(&Polygon::empty()))
            } else {
                Ok(polygon_to_value(&hull))
            }
        }),
        DataType::Geo(GeoKind::Polygon),
    ))
}

/** `polygons_intersection(p1, p2)` — boolean intersection of two polygonal geometries as `MultiPolygon`. */
fn build_polygons_intersection(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let s1 = GeoInputShape::polygonal(&args[0], name, 0)?;
    let s2 = GeoInputShape::polygonal(&args[1], name, 1)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let mp1 = s1.to_multipolygon(&vals[0], &fname)?;
            let mp2 = s2.to_multipolygon(&vals[1], &fname)?;
            let res = if mp1.0.is_empty() || mp2.0.is_empty() {
                MultiPolygon::new(Vec::new())
            } else {
                mp1.intersection(&mp2)
            };
            Ok(multipolygon_to_value(&res))
        }),
        DataType::Geo(GeoKind::MultiPolygon),
    ))
}

/** `polygons_union(p1, p2)` — boolean union of two polygonal geometries as `MultiPolygon`. */
fn build_polygons_union(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let s1 = GeoInputShape::polygonal(&args[0], name, 0)?;
    let s2 = GeoInputShape::polygonal(&args[1], name, 1)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let mp1 = s1.to_multipolygon(&vals[0], &fname)?;
            let mp2 = s2.to_multipolygon(&vals[1], &fname)?;
            let res = match (mp1.0.is_empty(), mp2.0.is_empty()) {
                (true, true) => MultiPolygon::new(Vec::new()),
                (true, false) => mp2,
                (false, true) => mp1,
                (false, false) => mp1.union(&mp2),
            };
            Ok(multipolygon_to_value(&res))
        }),
        DataType::Geo(GeoKind::MultiPolygon),
    ))
}

/** `st_intersection(g1, g2)` — geometric intersection as `Geometry`. */
fn build_st_intersection(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let s1 = GeoInputShape::from_type(&args[0], false, name, 0)?;
    let s2 = GeoInputShape::from_type(&args[1], false, name, 1)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let (_, g1) = s1.to_geo(&vals[0], &fname)?;
            let (_, g2) = s2.to_geo(&vals[1], &fname)?;
            eval_st_intersection(&g1, &g2, &fname)
        }),
        DataType::Geo(GeoKind::Geometry),
    ))
}

fn eval_st_intersection(g1: &Geometry<f64>, g2: &Geometry<f64>, name: &str) -> Result<Value> {
    if g1.is_empty() || g2.is_empty() {
        return Ok(empty_geometry_like(g1));
    }
    match (g1, g2) {
        (
            Geometry::Polygon(_) | Geometry::MultiPolygon(_),
            Geometry::Polygon(_) | Geometry::MultiPolygon(_),
        ) => {
            let mp1 = as_multipolygon(g1);
            let mp2 = as_multipolygon(g2);
            Ok(multipolygon_to_geometry_value(mp1.intersection(&mp2)))
        }
        (Geometry::Point(p), other) | (other, Geometry::Point(p)) => {
            if other.intersects(p) {
                Ok(wrap_geometry(GeoKind::Point, point_to_value(*p)))
            } else {
                Ok(wrap_geometry(
                    GeoKind::MultiPoint,
                    multipoint_to_value(&MultiPoint::new(Vec::new())),
                ))
            }
        }
        (Geometry::MultiPoint(mp), other) | (other, Geometry::MultiPoint(mp)) => {
            let kept: Vec<Point<f64>> =
                mp.0.iter()
                    .copied()
                    .filter(|p| other.intersects(p))
                    .collect();
            Ok(points_to_geometry_value(kept))
        }
        (
            Geometry::LineString(_) | Geometry::MultiLineString(_),
            Geometry::Polygon(_) | Geometry::MultiPolygon(_),
        ) => {
            let mls = as_multilinestring(g1);
            let mp = as_multipolygon(g2);
            let clipped = mp.clip(&mls, false);
            Ok(multilinestring_to_geometry_value(clipped))
        }
        (
            Geometry::Polygon(_) | Geometry::MultiPolygon(_),
            Geometry::LineString(_) | Geometry::MultiLineString(_),
        ) => {
            let mp = as_multipolygon(g1);
            let mls = as_multilinestring(g2);
            let clipped = mp.clip(&mls, false);
            Ok(multilinestring_to_geometry_value(clipped))
        }
        (
            Geometry::LineString(_) | Geometry::MultiLineString(_),
            Geometry::LineString(_) | Geometry::MultiLineString(_),
        ) => {
            let mls1 = as_multilinestring(g1);
            let mls2 = as_multilinestring(g2);
            let mut pts = Vec::new();
            let mut segs = Vec::new();
            for l1 in mls1.lines_iter() {
                for l2 in mls2.lines_iter() {
                    if let Some(inter) = line_intersection(l1, l2) {
                        match inter {
                            LineIntersection::SinglePoint { intersection, .. } => {
                                let p = Point::from(intersection);
                                if !pts.contains(&p) {
                                    pts.push(p);
                                }
                            }
                            LineIntersection::Collinear { intersection } => {
                                segs.push(LineString::new(vec![
                                    intersection.start,
                                    intersection.end,
                                ]));
                            }
                        }
                    }
                }
            }
            if !segs.is_empty() {
                Ok(multilinestring_to_geometry_value(MultiLineString::new(
                    segs,
                )))
            } else {
                Ok(points_to_geometry_value(pts))
            }
        }
        _ => Err(invalid_arg(
            name,
            "unsupported geometry combination for st_intersection",
        )),
    }
}

/** `st_union(g1, g2)` — geometric union as `Geometry`. */
fn build_st_union(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let s1 = GeoInputShape::from_type(&args[0], false, name, 0)?;
    let s2 = GeoInputShape::from_type(&args[1], false, name, 1)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let (_, g1) = s1.to_geo(&vals[0], &fname)?;
            let (_, g2) = s2.to_geo(&vals[1], &fname)?;
            eval_st_union(&g1, &g2, &fname)
        }),
        DataType::Geo(GeoKind::Geometry),
    ))
}

fn eval_st_union(g1: &Geometry<f64>, g2: &Geometry<f64>, name: &str) -> Result<Value> {
    if g1.is_empty() {
        return geo_to_geometry_value(g2, name);
    }
    if g2.is_empty() {
        return geo_to_geometry_value(g1, name);
    }
    match (g1, g2) {
        (
            Geometry::Polygon(_) | Geometry::MultiPolygon(_),
            Geometry::Polygon(_) | Geometry::MultiPolygon(_),
        ) => {
            let mp1 = as_multipolygon(g1);
            let mp2 = as_multipolygon(g2);
            Ok(multipolygon_to_geometry_value(mp1.union(&mp2)))
        }
        (
            Geometry::Point(_) | Geometry::MultiPoint(_),
            Geometry::Point(_) | Geometry::MultiPoint(_),
        ) => {
            let mut pts: Vec<Point<f64>> = g1.coords_iter().map(Point::from).collect();
            for c in g2.coords_iter() {
                let p = Point::from(c);
                if !pts.contains(&p) {
                    pts.push(p);
                }
            }
            Ok(points_to_geometry_value(pts))
        }
        (
            Geometry::LineString(_) | Geometry::MultiLineString(_),
            Geometry::LineString(_) | Geometry::MultiLineString(_),
        ) => {
            let mut lines = as_multilinestring(g1).0;
            lines.extend(as_multilinestring(g2).0);
            Ok(multilinestring_to_geometry_value(MultiLineString::new(
                lines,
            )))
        }
        _ => Err(invalid_arg(
            name,
            "st_union requires two geometries of the same dimension (points, lines, or polygons)",
        )),
    }
}

/** `st_difference(g1, g2)` — geometric difference `g1 \ g2` as `Geometry`. */
fn build_st_difference(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let s1 = GeoInputShape::from_type(&args[0], false, name, 0)?;
    let s2 = GeoInputShape::from_type(&args[1], false, name, 1)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let (_, g1) = s1.to_geo(&vals[0], &fname)?;
            let (_, g2) = s2.to_geo(&vals[1], &fname)?;
            eval_st_difference(&g1, &g2, &fname)
        }),
        DataType::Geo(GeoKind::Geometry),
    ))
}

fn eval_st_difference(g1: &Geometry<f64>, g2: &Geometry<f64>, name: &str) -> Result<Value> {
    if g1.is_empty() || g2.is_empty() {
        return geo_to_geometry_value(g1, name);
    }
    match (g1, g2) {
        (
            Geometry::Polygon(_) | Geometry::MultiPolygon(_),
            Geometry::Polygon(_) | Geometry::MultiPolygon(_),
        ) => {
            let mp1 = as_multipolygon(g1);
            let mp2 = as_multipolygon(g2);
            Ok(multipolygon_to_geometry_value(mp1.difference(&mp2)))
        }
        (Geometry::Point(p), other) => {
            if other.intersects(p) {
                Ok(wrap_geometry(
                    GeoKind::MultiPoint,
                    multipoint_to_value(&MultiPoint::new(Vec::new())),
                ))
            } else {
                Ok(wrap_geometry(GeoKind::Point, point_to_value(*p)))
            }
        }
        (Geometry::MultiPoint(mp), other) => {
            let kept: Vec<Point<f64>> =
                mp.0.iter()
                    .copied()
                    .filter(|p| !other.intersects(p))
                    .collect();
            Ok(points_to_geometry_value(kept))
        }
        (
            Geometry::LineString(_) | Geometry::MultiLineString(_),
            Geometry::Polygon(_) | Geometry::MultiPolygon(_),
        ) => {
            let mls = as_multilinestring(g1);
            let mp = as_multipolygon(g2);
            let clipped = mp.clip(&mls, true);
            Ok(multilinestring_to_geometry_value(clipped))
        }
        // Subtracting lower-dimensional geometries from a higher-dimensional geometry leaves it unchanged.
        (Geometry::Polygon(_) | Geometry::MultiPolygon(_), _)
        | (
            Geometry::LineString(_) | Geometry::MultiLineString(_),
            Geometry::Point(_) | Geometry::MultiPoint(_),
        ) => geo_to_geometry_value(g1, name),
        _ => Err(invalid_arg(
            name,
            "unsupported geometry combination for st_difference",
        )),
    }
}

/**
 * `st_simplify(g, tolerance)` — Ramer-Douglas-Peucker simplification preserving the
 * concrete geometry type (or returning `Geometry` when `g` is `Geometry`).
 */
fn build_st_simplify(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let shape = GeoInputShape::from_type(&args[0], false, name, 0)?;
    if !is_numeric(&args[1]) {
        return Err(illegal_argument(name, 1, &args[1]));
    }
    let tol_ty = args[1].clone();
    let ret_ty = match &shape {
        GeoInputShape::Point(..) => DataType::Geo(GeoKind::Point),
        GeoInputShape::Ring(..) => DataType::Geo(GeoKind::Ring),
        GeoInputShape::LineString(..) => DataType::Geo(GeoKind::LineString),
        GeoInputShape::MultiPoint(..) => DataType::Geo(GeoKind::MultiPoint),
        GeoInputShape::MultiLineString(..) => DataType::Geo(GeoKind::MultiLineString),
        GeoInputShape::Polygon(..) => DataType::Geo(GeoKind::Polygon),
        GeoInputShape::MultiPolygon(..) => DataType::Geo(GeoKind::MultiPolygon),
        GeoInputShape::Geometry => DataType::Geo(GeoKind::Geometry),
    };
    let wrap_as_geometry = matches!(shape, GeoInputShape::Geometry);
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let tol = value_to_f64(&vals[1], &tol_ty, &fname)?;
            if tol < 0.0 {
                return Err(invalid_arg(
                    &fname,
                    "simplification tolerance must be non-negative",
                ));
            }
            let (kind, g) = shape.to_geo(&vals[0], &fname)?;
            let simplified_inner = match (kind, g) {
                (GeoKind::Point, Geometry::Point(p)) => point_to_value(p),
                (GeoKind::MultiPoint, Geometry::MultiPoint(mp)) => multipoint_to_value(&mp),
                (GeoKind::Ring, Geometry::Polygon(poly)) => {
                    let s = poly.exterior().simplify(tol);
                    linestring_to_value(&s)
                }
                (GeoKind::LineString, Geometry::LineString(ls)) => {
                    linestring_to_value(&ls.simplify(tol))
                }
                (GeoKind::MultiLineString, Geometry::MultiLineString(mls)) => {
                    multilinestring_to_value(&mls.simplify(tol))
                }
                (GeoKind::Polygon, Geometry::Polygon(poly)) => {
                    polygon_to_value(&poly.simplify(tol))
                }
                (GeoKind::MultiPolygon, Geometry::MultiPolygon(mp)) => {
                    multipolygon_to_value(&mp.simplify(tol))
                }
                _ => {
                    return Err(invalid_arg(
                        &fname,
                        "unexpected geometry variant during simplification",
                    ));
                }
            };
            if wrap_as_geometry {
                Ok(wrap_geometry(kind, simplified_inner))
            } else {
                Ok(simplified_inner)
            }
        }),
        ret_ty,
    ))
}

/** `st_num_points(g)` — total number of vertices stored in `g` (`UInt64`). */
fn build_st_num_points(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let shape = GeoInputShape::from_type(&args[0], false, name, 0)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            // Validate coordinates are well-formed while counting stored vertices.
            let _ = shape.to_geo(&vals[0], &fname)?;
            let kind = match &shape {
                GeoInputShape::Geometry => GeoKind::Geometry,
                other => other.runtime_kind(&vals[0], &fname)?,
            };
            let count = count_value_points(kind, &vals[0])?;
            Ok(Value::UInt64(count))
        }),
        DataType::UInt64,
    ))
}

/** `st_geometry_type(g)` — geometry type name (`Point`, `Ring`, `LineString`, `MultiPoint`, `MultiLineString`, `Polygon`, `MultiPolygon`). */
fn build_st_geometry_type(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let shape = GeoInputShape::from_type(&args[0], false, name, 0)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let kind = shape.runtime_kind(&vals[0], &fname)?;
            Ok(Value::string(kind.name()))
        }),
        DataType::String,
    ))
}

fn as_multipolygon(g: &Geometry<f64>) -> MultiPolygon<f64> {
    match g {
        Geometry::Polygon(p) if !p.exterior().0.is_empty() => MultiPolygon::new(vec![p.clone()]),
        Geometry::Polygon(_) => MultiPolygon::new(Vec::new()),
        Geometry::MultiPolygon(mp) => mp.clone(),
        _ => MultiPolygon::new(Vec::new()),
    }
}

fn as_multilinestring(g: &Geometry<f64>) -> MultiLineString<f64> {
    match g {
        Geometry::LineString(ls) if !ls.0.is_empty() => MultiLineString::new(vec![ls.clone()]),
        Geometry::LineString(_) => MultiLineString::new(Vec::new()),
        Geometry::MultiLineString(mls) => mls.clone(),
        _ => MultiLineString::new(Vec::new()),
    }
}

fn points_to_geometry_value(pts: Vec<Point<f64>>) -> Value {
    if pts.len() == 1 {
        wrap_geometry(GeoKind::Point, point_to_value(pts[0]))
    } else {
        wrap_geometry(
            GeoKind::MultiPoint,
            multipoint_to_value(&MultiPoint::new(pts)),
        )
    }
}

fn multilinestring_to_geometry_value(mls: MultiLineString<f64>) -> Value {
    if mls.0.len() == 1 {
        wrap_geometry(GeoKind::LineString, linestring_to_value(&mls.0[0]))
    } else {
        wrap_geometry(GeoKind::MultiLineString, multilinestring_to_value(&mls))
    }
}

fn empty_geometry_like(g: &Geometry<f64>) -> Value {
    match g {
        Geometry::Point(_) | Geometry::MultiPoint(_) => wrap_geometry(
            GeoKind::MultiPoint,
            multipoint_to_value(&MultiPoint::new(Vec::new())),
        ),
        Geometry::LineString(_) | Geometry::MultiLineString(_) => wrap_geometry(
            GeoKind::MultiLineString,
            multilinestring_to_value(&MultiLineString::new(Vec::new())),
        ),
        _ => wrap_geometry(
            GeoKind::MultiPolygon,
            multipolygon_to_value(&MultiPolygon::new(Vec::new())),
        ),
    }
}
