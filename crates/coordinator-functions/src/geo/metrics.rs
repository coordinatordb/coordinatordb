/*!
 * Geospatial distance, angle, area, perimeter, and length functions:
 * `geo_distance`, `great_circle_distance`, `great_circle_angle`, `st_distance`,
 * `st_area`, `polygon_area`, `st_perimeter`, `polygon_perimeter`, and `st_length`.
 */

use coordinator_types::{DataType, GeoKind, Result, Value};
use geo::{Area, Distance, Euclidean, Geodesic, Geometry, HasDimensions, Haversine, Length, Point};

use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{illegal_argument, is_numeric};

use super::convert::GeoInputShape;
use super::{GeoBody, add_geo, geo_body, validate_lon_lat, value_to_f64};

/** Register distance and metric geospatial functions. */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    // Geographic functions accept either `(lon1, lat1, lon2, lat2)` or `(p1, p2)`.
    for (name, build) in [
        (
            "geo_distance",
            build_geo_distance as fn(&str, &[DataType]) -> Result<(GeoBody, DataType)>,
        ),
        ("great_circle_distance", build_great_circle_distance),
        ("great_circle_angle", build_great_circle_angle),
    ] {
        add_geo(reg, name, Arity::Exact(4), build);
        add_geo(reg, name, Arity::Exact(2), build);
    }

    add_geo(reg, "st_distance", Arity::Exact(2), build_st_distance);
    add_geo(reg, "st_area", Arity::Exact(1), build_st_area);
    add_geo(reg, "polygon_area", Arity::Exact(1), build_polygon_area);
    add_geo(reg, "st_perimeter", Arity::Exact(1), build_st_perimeter);
    add_geo(
        reg,
        "polygon_perimeter",
        Arity::Exact(1),
        build_polygon_perimeter,
    );
    add_geo(reg, "st_length", Arity::Exact(1), build_st_length);
}

#[derive(Clone, Copy)]
enum GeographicMetric {
    GeodesicMeters,
    HaversineMeters,
    GreatCircleAngleDeg,
}

fn build_geo_distance(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    build_geographic_pair(name, args, GeographicMetric::GeodesicMeters)
}

fn build_great_circle_distance(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    build_geographic_pair(name, args, GeographicMetric::HaversineMeters)
}

fn build_great_circle_angle(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    build_geographic_pair(name, args, GeographicMetric::GreatCircleAngleDeg)
}

/**
 * Bind a geographic distance/angle function over either 4 numeric scalar coordinates
 * `(lon1, lat1, lon2, lat2)` or 2 point geometries `(p1, p2)`.
 */
fn build_geographic_pair(
    name: &str,
    args: &[DataType],
    metric: GeographicMetric,
) -> Result<(GeoBody, DataType)> {
    let fname: Box<str> = name.into();
    if args.len() == 4 {
        for (i, ty) in args.iter().enumerate() {
            if !is_numeric(ty) {
                return Err(illegal_argument(name, i, ty));
            }
        }
        let types: [DataType; 4] = [
            args[0].clone(),
            args[1].clone(),
            args[2].clone(),
            args[3].clone(),
        ];
        return Ok((
            geo_body(move |vals| {
                let lon1 = value_to_f64(&vals[0], &types[0], &fname)?;
                let lat1 = value_to_f64(&vals[1], &types[1], &fname)?;
                let lon2 = value_to_f64(&vals[2], &types[2], &fname)?;
                let lat2 = value_to_f64(&vals[3], &types[3], &fname)?;
                eval_geographic(lon1, lat1, lon2, lat2, metric, &fname)
            }),
            DataType::Float64,
        ));
    }

    let s1 = GeoInputShape::point_or_geometry(&args[0], name, 0)?;
    let s2 = GeoInputShape::point_or_geometry(&args[1], name, 1)?;
    Ok((
        geo_body(move |vals| {
            let p1 = s1.to_point(&vals[0], &fname)?;
            let p2 = s2.to_point(&vals[1], &fname)?;
            eval_geographic(p1.x(), p1.y(), p2.x(), p2.y(), metric, &fname)
        }),
        DataType::Float64,
    ))
}

fn eval_geographic(
    lon1: f64,
    lat1: f64,
    lon2: f64,
    lat2: f64,
    metric: GeographicMetric,
    name: &str,
) -> Result<Value> {
    let (lon1, lat1) = validate_lon_lat(lon1, lat1, name)?;
    let (lon2, lat2) = validate_lon_lat(lon2, lat2, name)?;
    let result = match metric {
        GeographicMetric::GeodesicMeters => {
            Geodesic.distance(Point::new(lon1, lat1), Point::new(lon2, lat2))
        }
        GeographicMetric::HaversineMeters => {
            Haversine.distance(Point::new(lon1, lat1), Point::new(lon2, lat2))
        }
        GeographicMetric::GreatCircleAngleDeg => {
            let lat1_r = lat1.to_radians();
            let lat2_r = lat2.to_radians();
            let dlat = (lat2 - lat1).to_radians();
            let dlon = (lon2 - lon1).to_radians();
            let sin_dlat = (dlat * 0.5).sin();
            let sin_dlon = (dlon * 0.5).sin();
            let a = (sin_dlat * sin_dlat + lat1_r.cos() * lat2_r.cos() * sin_dlon * sin_dlon)
                .clamp(0.0, 1.0);
            let rad = 2.0 * a.sqrt().atan2((1.0 - a).sqrt());
            rad.to_degrees()
        }
    };
    Ok(Value::Float64(result))
}

/** `st_distance(g1, g2)` — minimum planar Euclidean distance between two geometries. */
fn build_st_distance(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let s1 = GeoInputShape::from_type(&args[0], false, name, 0)?;
    let s2 = GeoInputShape::from_type(&args[1], false, name, 1)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let (_, g1) = s1.to_geo(&vals[0], &fname)?;
            let (_, g2) = s2.to_geo(&vals[1], &fname)?;
            if g1.is_empty() || g2.is_empty() {
                return Ok(Value::Float64(f64::NAN));
            }
            Ok(Value::Float64(Euclidean.distance(&g1, &g2)))
        }),
        DataType::Float64,
    ))
}

/** `st_area(g)` — unsigned planar area of any geometry (0.0 for points and lines). */
fn build_st_area(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let shape = GeoInputShape::from_type(&args[0], false, name, 0)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let (_, g) = shape.to_geo(&vals[0], &fname)?;
            Ok(Value::Float64(g.unsigned_area()))
        }),
        DataType::Float64,
    ))
}

/** `polygon_area(p)` — unsigned planar area of a `Ring`, `Polygon`, `MultiPolygon`, or `Geometry`. */
fn build_polygon_area(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let shape = GeoInputShape::polygonal(&args[0], name, 0)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let mp = shape.to_multipolygon(&vals[0], &fname)?;
            Ok(Value::Float64(mp.unsigned_area()))
        }),
        DataType::Float64,
    ))
}

/** `st_perimeter(g)` — planar perimeter of polygonal geometries (`Ring`, `Polygon`, `MultiPolygon`); 0.0 for points and lines. */
fn build_st_perimeter(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let shape = GeoInputShape::from_type(&args[0], false, name, 0)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let (_, g) = shape.to_geo(&vals[0], &fname)?;
            Ok(Value::Float64(geometry_perimeter(&g)))
        }),
        DataType::Float64,
    ))
}

/** `polygon_perimeter(p)` — planar perimeter of a `Ring`, `Polygon`, `MultiPolygon`, or `Geometry`. */
fn build_polygon_perimeter(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let shape = GeoInputShape::polygonal(&args[0], name, 0)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let mp = shape.to_multipolygon(&vals[0], &fname)?;
            Ok(Value::Float64(multipolygon_perimeter(&mp)))
        }),
        DataType::Float64,
    ))
}

/** `st_length(g)` — planar Euclidean length of linear geometries (`LineString`, `MultiLineString`, `Ring`); 0.0 for points and polygons. */
fn build_st_length(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let shape = GeoInputShape::from_type(&args[0], false, name, 0)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let (kind, g) = shape.to_geo(&vals[0], &fname)?;
            let len = match (&kind, &g) {
                (GeoKind::Ring, Geometry::Polygon(poly)) => Euclidean.length(poly.exterior()),
                (_, Geometry::LineString(ls)) => Euclidean.length(ls),
                (_, Geometry::MultiLineString(mls)) => Euclidean.length(mls),
                _ => 0.0,
            };
            Ok(Value::Float64(len))
        }),
        DataType::Float64,
    ))
}

fn polygon_perimeter_f64(poly: &geo::Polygon<f64>) -> f64 {
    let mut total = Euclidean.length(poly.exterior());
    for hole in poly.interiors() {
        total += Euclidean.length(hole);
    }
    total
}

fn multipolygon_perimeter(mp: &geo::MultiPolygon<f64>) -> f64 {
    mp.0.iter().map(polygon_perimeter_f64).sum()
}

fn geometry_perimeter(geom: &Geometry<f64>) -> f64 {
    match geom {
        Geometry::Polygon(poly) => polygon_perimeter_f64(poly),
        Geometry::MultiPolygon(mp) => multipolygon_perimeter(mp),
        _ => 0.0,
    }
}
