/*!
 * Bidirectional conversion between CoordinatorDB [`Value`] / [`DataType::Geo`] values
 * and `geo::Geometry<f64>`.
 *
 * All eight `GeoKind` domains (`Point`, `Ring`, `LineString`, `MultiPoint`,
 * `MultiLineString`, `Polygon`, `MultiPolygon`, `Geometry`) are supported, along with
 * uncast numeric coordinate tuples and nested arrays (`(x, y)`, `[(x, y), ...]`,
 * `[[(x, y), ...]]`, `[[[(x, y), ...]]]`). Every coordinate is validated to be finite
 * before handing it to `geo` algorithms.
 */

use coordinator_types::{DataType, Error, GeoKind, Result, Value};
use geo::{Coord, Geometry, LineString, MultiLineString, MultiPoint, MultiPolygon, Point, Polygon};

use crate::signature::{illegal_argument, is_numeric};

use super::{incorrect_data, invalid_arg, value_to_f64};

/** How a geometry argument's value should be interpreted during conversion. */
#[derive(Debug, Clone)]
pub(crate) enum GeoInputShape {
    /** `Point` or `Tuple(num, num)`. */
    Point(DataType, DataType),
    /** `Ring` or raw `Array(Point)` treated as a closed linear ring (single-ring polygon). */
    Ring(DataType, DataType),
    /** `LineString` or raw `Array(Point)` treated as an open polyline. */
    LineString(DataType, DataType),
    /** `MultiPoint`. */
    MultiPoint(DataType, DataType),
    /** `MultiLineString`. */
    MultiLineString(DataType, DataType),
    /** `Polygon` or raw `Array(Array(Point))`. */
    Polygon(DataType, DataType),
    /** `MultiPolygon` or raw `Array(Array(Array(Point)))`. */
    MultiPolygon(DataType, DataType),
    /** `Geometry` (`Variant` tagged by [`GeoKind::GEOMETRY_MEMBERS`]). */
    Geometry,
}

impl GeoInputShape {
    /**
     * Classify a general geometry argument type.
     *
     * Raw uncast `Array(Point)` is treated as `LineString` by default; pass
     * `raw_1d_as_ring = true` in polygon-focused functions (`polygon_area`,
     * `point_in_polygon`, etc.) so `[(0,0),(1,0),(1,1)]` is treated as a `Ring`.
     */
    pub(crate) fn from_type(
        ty: &DataType,
        raw_1d_as_ring: bool,
        name: &str,
        arg_idx: usize,
    ) -> Result<Self> {
        match ty {
            DataType::Geo(GeoKind::Point) => Ok(Self::Point(DataType::Float64, DataType::Float64)),
            DataType::Geo(GeoKind::Ring) => Ok(Self::Ring(DataType::Float64, DataType::Float64)),
            DataType::Geo(GeoKind::LineString) => {
                Ok(Self::LineString(DataType::Float64, DataType::Float64))
            }
            DataType::Geo(GeoKind::MultiPoint) => {
                Ok(Self::MultiPoint(DataType::Float64, DataType::Float64))
            }
            DataType::Geo(GeoKind::MultiLineString) => {
                Ok(Self::MultiLineString(DataType::Float64, DataType::Float64))
            }
            DataType::Geo(GeoKind::Polygon) => {
                Ok(Self::Polygon(DataType::Float64, DataType::Float64))
            }
            DataType::Geo(GeoKind::MultiPolygon) => {
                Ok(Self::MultiPolygon(DataType::Float64, DataType::Float64))
            }
            DataType::Geo(GeoKind::Geometry) => Ok(Self::Geometry),
            other => {
                if let Some((tx, ty_c)) = point_coord_types(other) {
                    return Ok(Self::Point(tx, ty_c));
                }
                if let DataType::Array(e1) = other {
                    if let Some((tx, ty_c)) = point_coord_types(e1) {
                        return Ok(if raw_1d_as_ring {
                            Self::Ring(tx, ty_c)
                        } else {
                            Self::LineString(tx, ty_c)
                        });
                    }
                    if let DataType::Array(e2) = e1.as_ref() {
                        if let Some((tx, ty_c)) = point_coord_types(e2) {
                            return Ok(Self::Polygon(tx, ty_c));
                        }
                        if let DataType::Array(e3) = e2.as_ref()
                            && let Some((tx, ty_c)) = point_coord_types(e3)
                        {
                            return Ok(Self::MultiPolygon(tx, ty_c));
                        }
                    }
                }
                Err(illegal_argument(name, arg_idx, ty))
            }
        }
    }

    /** Classify an argument expected to be a `Point`, 2-element numeric `Tuple`, or `Geometry`. */
    pub(crate) fn point_or_geometry(ty: &DataType, name: &str, arg_idx: usize) -> Result<Self> {
        match ty {
            DataType::Geo(GeoKind::Point) => Ok(Self::Point(DataType::Float64, DataType::Float64)),
            DataType::Geo(GeoKind::Geometry) => Ok(Self::Geometry),
            other => match point_coord_types(other) {
                Some((tx, ty_c)) => Ok(Self::Point(tx, ty_c)),
                None => Err(illegal_argument(name, arg_idx, ty)),
            },
        }
    }

    /** Classify an argument expected to be a polygonal geometry (`Ring`, `Polygon`, `MultiPolygon`, `Geometry`, or nested coordinate arrays). */
    pub(crate) fn polygonal(ty: &DataType, name: &str, arg_idx: usize) -> Result<Self> {
        let shape = Self::from_type(ty, true, name, arg_idx)?;
        match shape {
            Self::Ring(..) | Self::Polygon(..) | Self::MultiPolygon(..) | Self::Geometry => {
                Ok(shape)
            }
            _ => Err(illegal_argument(name, arg_idx, ty)),
        }
    }

    /** Classify a single ring argument (`Ring` or `Array(Point)`). */
    pub(crate) fn ring(ty: &DataType, name: &str, arg_idx: usize) -> Result<(DataType, DataType)> {
        match ty {
            DataType::Geo(GeoKind::Ring) => Ok((DataType::Float64, DataType::Float64)),
            DataType::Array(elem) => {
                point_coord_types(elem).ok_or_else(|| illegal_argument(name, arg_idx, ty))
            }
            _ => Err(illegal_argument(name, arg_idx, ty)),
        }
    }

    /**
     * Concrete [`GeoKind`] for static inputs, or inspect the `Variant` discriminator for
     * `Geometry`.
     */
    pub(crate) fn runtime_kind(&self, val: &Value, name: &str) -> Result<GeoKind> {
        match self {
            Self::Point(..) => Ok(GeoKind::Point),
            Self::Ring(..) => Ok(GeoKind::Ring),
            Self::LineString(..) => Ok(GeoKind::LineString),
            Self::MultiPoint(..) => Ok(GeoKind::MultiPoint),
            Self::MultiLineString(..) => Ok(GeoKind::MultiLineString),
            Self::Polygon(..) => Ok(GeoKind::Polygon),
            Self::MultiPolygon(..) => Ok(GeoKind::MultiPolygon),
            Self::Geometry => {
                let Value::Variant(held) = val else {
                    return Err(Error::internal(format!(
                        "{name}: expected Variant value for Geometry"
                    )));
                };
                GeoKind::GEOMETRY_MEMBERS
                    .get(held.0 as usize)
                    .copied()
                    .ok_or_else(|| {
                        incorrect_data(name, format!("invalid Geometry discriminator {}", held.0))
                    })
            }
        }
    }

    /**
     * Parse `val` into a `geo::Geometry<f64>` along with its original [`GeoKind`].
     *
     * Note that `GeoKind::Ring` converts to `Geometry::Polygon(Polygon::new(ring, vec![]))`
     * so area, perimeter, containment, boolean operations, WKT, and GeoJSON treat it as a
     * filled closed ring. Callers that need linear semantics on `Ring` (such as `st_length`)
     * inspect the returned [`GeoKind`].
     */
    pub(crate) fn to_geo(&self, val: &Value, name: &str) -> Result<(GeoKind, Geometry<f64>)> {
        match self {
            Self::Point(tx, ty) => {
                let c = decode_coord(val, tx, ty, name)?;
                Ok((GeoKind::Point, Geometry::Point(Point::from(c))))
            }
            Self::Ring(tx, ty) => {
                let ring = decode_linestring(val, tx, ty, name)?;
                let poly = if ring.0.is_empty() {
                    Polygon::empty()
                } else {
                    Polygon::new(ring, Vec::new())
                };
                Ok((GeoKind::Ring, Geometry::Polygon(poly)))
            }
            Self::LineString(tx, ty) => {
                let ls = decode_linestring(val, tx, ty, name)?;
                Ok((GeoKind::LineString, Geometry::LineString(ls)))
            }
            Self::MultiPoint(tx, ty) => {
                let mp = decode_multipoint(val, tx, ty, name)?;
                Ok((GeoKind::MultiPoint, Geometry::MultiPoint(mp)))
            }
            Self::MultiLineString(tx, ty) => {
                let mls = decode_multilinestring(val, tx, ty, name)?;
                Ok((GeoKind::MultiLineString, Geometry::MultiLineString(mls)))
            }
            Self::Polygon(tx, ty) => {
                let poly = decode_polygon(val, tx, ty, name)?;
                Ok((GeoKind::Polygon, Geometry::Polygon(poly)))
            }
            Self::MultiPolygon(tx, ty) => {
                let mp = decode_multipolygon(val, tx, ty, name)?;
                Ok((GeoKind::MultiPolygon, Geometry::MultiPolygon(mp)))
            }
            Self::Geometry => {
                let Value::Variant(held) = val else {
                    return Err(Error::internal(format!(
                        "{name}: expected Variant value for Geometry"
                    )));
                };
                let kind = GeoKind::GEOMETRY_MEMBERS
                    .get(held.0 as usize)
                    .copied()
                    .ok_or_else(|| {
                        incorrect_data(name, format!("invalid Geometry discriminator {}", held.0))
                    })?;
                let inner_shape = match kind {
                    GeoKind::Point => Self::Point(DataType::Float64, DataType::Float64),
                    GeoKind::Ring => Self::Ring(DataType::Float64, DataType::Float64),
                    GeoKind::LineString => Self::LineString(DataType::Float64, DataType::Float64),
                    GeoKind::MultiPoint => Self::MultiPoint(DataType::Float64, DataType::Float64),
                    GeoKind::MultiLineString => {
                        Self::MultiLineString(DataType::Float64, DataType::Float64)
                    }
                    GeoKind::Polygon => Self::Polygon(DataType::Float64, DataType::Float64),
                    GeoKind::MultiPolygon => {
                        Self::MultiPolygon(DataType::Float64, DataType::Float64)
                    }
                    GeoKind::Geometry => {
                        return Err(incorrect_data(name, "nested Geometry is not allowed"));
                    }
                };
                inner_shape.to_geo(&held.1, name)
            }
        }
    }

    /** Extract a `Point<f64>` from a `Point`, 2-tuple, or `Geometry` holding a `Point`. */
    pub(crate) fn to_point(&self, val: &Value, name: &str) -> Result<Point<f64>> {
        let (kind, geom) = self.to_geo(val, name)?;
        match geom {
            Geometry::Point(p) => Ok(p),
            _ => Err(invalid_arg(
                name,
                format!("expected Point geometry, got {}", kind.name()),
            )),
        }
    }

    /** Extract a `MultiPolygon<f64>` from a `Ring`, `Polygon`, `MultiPolygon`, or `Geometry`. */
    pub(crate) fn to_multipolygon(&self, val: &Value, name: &str) -> Result<MultiPolygon<f64>> {
        let (kind, geom) = self.to_geo(val, name)?;
        match geom {
            Geometry::Polygon(p) => {
                if p.exterior().0.is_empty() {
                    Ok(MultiPolygon::new(Vec::new()))
                } else {
                    Ok(MultiPolygon::new(vec![p]))
                }
            }
            Geometry::MultiPolygon(mp) => Ok(mp),
            _ => Err(invalid_arg(
                name,
                format!(
                    "expected Ring, Polygon, or MultiPolygon geometry, got {}",
                    kind.name()
                ),
            )),
        }
    }
}

/** Return the two coordinate numeric types when `ty` is `Point` or `Tuple(num, num)`. */
pub(crate) fn point_coord_types(ty: &DataType) -> Option<(DataType, DataType)> {
    match ty {
        DataType::Geo(GeoKind::Point) => Some((DataType::Float64, DataType::Float64)),
        DataType::Tuple(def)
            if def.elements.len() == 2
                && is_numeric(&def.elements[0])
                && is_numeric(&def.elements[1]) =>
        {
            Some((def.elements[0].clone(), def.elements[1].clone()))
        }
        _ => None,
    }
}

/** Decode a single `(x, y)` point tuple into a finite `Coord<f64>`. */
pub(crate) fn decode_coord(
    val: &Value,
    tx: &DataType,
    ty: &DataType,
    name: &str,
) -> Result<Coord<f64>> {
    let Value::Tuple(items) = val else {
        return Err(Error::internal(format!(
            "{name}: expected 2-element tuple for Point"
        )));
    };
    if items.len() != 2 {
        return Err(invalid_arg(
            name,
            format!("point tuple must have 2 elements, got {}", items.len()),
        ));
    }
    let x = value_to_f64(&items[0], tx, name)?;
    let y = value_to_f64(&items[1], ty, name)?;
    Ok(Coord { x, y })
}

/** Decode an `Array(Point)` into a `LineString<f64>`. */
pub(crate) fn decode_linestring(
    val: &Value,
    tx: &DataType,
    ty: &DataType,
    name: &str,
) -> Result<LineString<f64>> {
    let Value::Array(items) = val else {
        return Err(Error::internal(format!("{name}: expected array of points")));
    };
    let mut coords = Vec::with_capacity(items.len());
    for item in items.iter() {
        coords.push(decode_coord(item, tx, ty, name)?);
    }
    Ok(LineString::new(coords))
}

fn decode_multipoint(
    val: &Value,
    tx: &DataType,
    ty: &DataType,
    name: &str,
) -> Result<MultiPoint<f64>> {
    let Value::Array(items) = val else {
        return Err(Error::internal(format!(
            "{name}: expected array of points for MultiPoint"
        )));
    };
    let mut pts = Vec::with_capacity(items.len());
    for item in items.iter() {
        pts.push(Point::from(decode_coord(item, tx, ty, name)?));
    }
    Ok(MultiPoint::new(pts))
}

fn decode_multilinestring(
    val: &Value,
    tx: &DataType,
    ty: &DataType,
    name: &str,
) -> Result<MultiLineString<f64>> {
    let Value::Array(lines) = val else {
        return Err(Error::internal(format!(
            "{name}: expected array of line strings"
        )));
    };
    let mut out = Vec::with_capacity(lines.len());
    for line in lines.iter() {
        out.push(decode_linestring(line, tx, ty, name)?);
    }
    Ok(MultiLineString::new(out))
}

fn decode_polygon(val: &Value, tx: &DataType, ty: &DataType, name: &str) -> Result<Polygon<f64>> {
    let Value::Array(rings) = val else {
        return Err(Error::internal(format!(
            "{name}: expected array of rings for Polygon"
        )));
    };
    if rings.is_empty() {
        return Ok(Polygon::empty());
    }
    let exterior = decode_linestring(&rings[0], tx, ty, name)?;
    if exterior.0.is_empty() {
        return Ok(Polygon::empty());
    }
    let mut interiors = Vec::with_capacity(rings.len().saturating_sub(1));
    for ring in &rings[1..] {
        let hole = decode_linestring(ring, tx, ty, name)?;
        if !hole.0.is_empty() {
            interiors.push(hole);
        }
    }
    Ok(Polygon::new(exterior, interiors))
}

fn decode_multipolygon(
    val: &Value,
    tx: &DataType,
    ty: &DataType,
    name: &str,
) -> Result<MultiPolygon<f64>> {
    let Value::Array(polys) = val else {
        return Err(Error::internal(format!(
            "{name}: expected array of polygons for MultiPolygon"
        )));
    };
    let mut out = Vec::with_capacity(polys.len());
    for poly in polys.iter() {
        let p = decode_polygon(poly, tx, ty, name)?;
        if !p.exterior().0.is_empty() {
            out.push(p);
        }
    }
    Ok(MultiPolygon::new(out))
}

/** Count stored points in a geometry `Value` directly without closing rings artificially. */
pub(crate) fn count_value_points(kind: GeoKind, val: &Value) -> Result<u64> {
    match kind {
        GeoKind::Point => Ok(1),
        GeoKind::Ring | GeoKind::LineString | GeoKind::MultiPoint => {
            let Value::Array(items) = val else {
                return Err(Error::internal("expected array of points"));
            };
            Ok(items.len() as u64)
        }
        GeoKind::MultiLineString | GeoKind::Polygon => {
            let Value::Array(parts) = val else {
                return Err(Error::internal("expected array of rings or line strings"));
            };
            let mut total = 0u64;
            for part in parts.iter() {
                let Value::Array(pts) = part else {
                    return Err(Error::internal("expected array of points"));
                };
                total += pts.len() as u64;
            }
            Ok(total)
        }
        GeoKind::MultiPolygon => {
            let Value::Array(polys) = val else {
                return Err(Error::internal("expected array of polygons"));
            };
            let mut total = 0u64;
            for poly in polys.iter() {
                total += count_value_points(GeoKind::Polygon, poly)?;
            }
            Ok(total)
        }
        GeoKind::Geometry => {
            let Value::Variant(held) = val else {
                return Err(Error::internal("expected Variant value for Geometry"));
            };
            let member = GeoKind::GEOMETRY_MEMBERS
                .get(held.0 as usize)
                .copied()
                .ok_or_else(|| Error::internal("invalid Geometry discriminator"))?;
            count_value_points(member, &held.1)
        }
    }
}

// ---------------------------------------------------------------------------
// geo::Geometry<f64> -> CoordinatorDB Value
// ---------------------------------------------------------------------------

/** Discriminator index of `kind` inside `DataType::Geo(GeoKind::Geometry)`. */
pub(crate) fn geometry_discriminator(kind: GeoKind) -> u8 {
    GeoKind::GEOMETRY_MEMBERS
        .iter()
        .position(|&m| m == kind)
        .expect("concrete GeoKind is in GeoKind::GEOMETRY_MEMBERS") as u8
}

/** Wrap a concrete geometry `Value` as a `DataType::Geo(GeoKind::Geometry)` variant. */
pub(crate) fn wrap_geometry(kind: GeoKind, inner: Value) -> Value {
    Value::Variant(Box::new((geometry_discriminator(kind), inner)))
}

/** Convert a `Coord<f64>` into a `Point` `Value`. */
pub(crate) fn coord_to_value(c: Coord<f64>) -> Value {
    Value::Tuple(Box::new([Value::Float64(c.x), Value::Float64(c.y)]))
}

/** Convert a `Point<f64>` into a `Point` `Value`. */
pub(crate) fn point_to_value(p: Point<f64>) -> Value {
    coord_to_value(p.0)
}

/** Convert a `LineString<f64>` into a `LineString` or `Ring` `Value`. */
pub(crate) fn linestring_to_value(ls: &LineString<f64>) -> Value {
    Value::Array(ls.0.iter().copied().map(coord_to_value).collect())
}

/** Convert a `MultiPoint<f64>` into a `MultiPoint` `Value`. */
pub(crate) fn multipoint_to_value(mp: &MultiPoint<f64>) -> Value {
    Value::Array(mp.0.iter().copied().map(point_to_value).collect())
}

/** Convert a `MultiLineString<f64>` into a `MultiLineString` `Value`. */
pub(crate) fn multilinestring_to_value(mls: &MultiLineString<f64>) -> Value {
    Value::Array(mls.0.iter().map(linestring_to_value).collect())
}

/** Convert a `Polygon<f64>` into a `Polygon` `Value`. */
pub(crate) fn polygon_to_value(poly: &Polygon<f64>) -> Value {
    if poly.exterior().0.is_empty() {
        return Value::Array(Box::new([]));
    }
    let mut rings = Vec::with_capacity(1 + poly.interiors().len());
    rings.push(linestring_to_value(poly.exterior()));
    for hole in poly.interiors() {
        rings.push(linestring_to_value(hole));
    }
    Value::Array(rings.into_boxed_slice())
}

/** Convert a `MultiPolygon<f64>` into a `MultiPolygon` `Value`. */
pub(crate) fn multipolygon_to_value(mp: &MultiPolygon<f64>) -> Value {
    Value::Array(mp.0.iter().map(polygon_to_value).collect())
}

/**
 * Convert any `geo::Geometry<f64>` into a `DataType::Geo(GeoKind::Geometry)` [`Value`].
 *
 * `Rect`, `Triangle`, and `Line` are normalized to `Polygon` / `LineString`. Homogeneous
 * `GeometryCollection` values are flattened into their corresponding `Multi*` type; an
 * empty `GeometryCollection` becomes `Value::Null`; a heterogeneous collection fails with
 * `INCORRECT_DATA`.
 */
pub(crate) fn geo_to_geometry_value(geom: &Geometry<f64>, name: &str) -> Result<Value> {
    match geom {
        Geometry::Point(p) => {
            if !p.x().is_finite() || !p.y().is_finite() {
                return Err(incorrect_data(
                    name,
                    "geometry contains non-finite coordinates",
                ));
            }
            Ok(wrap_geometry(GeoKind::Point, point_to_value(*p)))
        }
        Geometry::Line(l) => {
            let ls = LineString::new(vec![l.start, l.end]);
            check_finite_ls(&ls, name)?;
            Ok(wrap_geometry(GeoKind::LineString, linestring_to_value(&ls)))
        }
        Geometry::LineString(ls) => {
            check_finite_ls(ls, name)?;
            Ok(wrap_geometry(GeoKind::LineString, linestring_to_value(ls)))
        }
        Geometry::Polygon(poly) => {
            check_finite_poly(poly, name)?;
            Ok(wrap_geometry(GeoKind::Polygon, polygon_to_value(poly)))
        }
        Geometry::MultiPoint(mp) => {
            for p in &mp.0 {
                if !p.x().is_finite() || !p.y().is_finite() {
                    return Err(incorrect_data(
                        name,
                        "geometry contains non-finite coordinates",
                    ));
                }
            }
            Ok(wrap_geometry(GeoKind::MultiPoint, multipoint_to_value(mp)))
        }
        Geometry::MultiLineString(mls) => {
            for ls in &mls.0 {
                check_finite_ls(ls, name)?;
            }
            Ok(wrap_geometry(
                GeoKind::MultiLineString,
                multilinestring_to_value(mls),
            ))
        }
        Geometry::MultiPolygon(mp) => {
            for poly in &mp.0 {
                check_finite_poly(poly, name)?;
            }
            Ok(wrap_geometry(
                GeoKind::MultiPolygon,
                multipolygon_to_value(mp),
            ))
        }
        Geometry::Rect(r) => {
            let poly = r.to_polygon();
            check_finite_poly(&poly, name)?;
            Ok(wrap_geometry(GeoKind::Polygon, polygon_to_value(&poly)))
        }
        Geometry::Triangle(t) => {
            let poly = t.to_polygon();
            check_finite_poly(&poly, name)?;
            Ok(wrap_geometry(GeoKind::Polygon, polygon_to_value(&poly)))
        }
        Geometry::GeometryCollection(gc) => {
            if gc.0.is_empty() {
                return Ok(Value::Null);
            }
            if gc.0.len() == 1 {
                return geo_to_geometry_value(&gc.0[0], name);
            }
            if gc
                .0
                .iter()
                .all(|g| matches!(g, Geometry::Point(_) | Geometry::MultiPoint(_)))
            {
                let mut pts = Vec::new();
                for g in &gc.0 {
                    match g {
                        Geometry::Point(p) => pts.push(*p),
                        Geometry::MultiPoint(mp) => pts.extend(mp.0.iter().copied()),
                        _ => unreachable!(),
                    }
                }
                return geo_to_geometry_value(&Geometry::MultiPoint(MultiPoint::new(pts)), name);
            }
            if gc
                .0
                .iter()
                .all(|g| matches!(g, Geometry::LineString(_) | Geometry::MultiLineString(_)))
            {
                let mut lines = Vec::new();
                for g in &gc.0 {
                    match g {
                        Geometry::LineString(ls) => lines.push(ls.clone()),
                        Geometry::MultiLineString(mls) => lines.extend(mls.0.iter().cloned()),
                        _ => unreachable!(),
                    }
                }
                return geo_to_geometry_value(
                    &Geometry::MultiLineString(MultiLineString::new(lines)),
                    name,
                );
            }
            if gc
                .0
                .iter()
                .all(|g| matches!(g, Geometry::Polygon(_) | Geometry::MultiPolygon(_)))
            {
                let mut polys = Vec::new();
                for g in &gc.0 {
                    match g {
                        Geometry::Polygon(p) => polys.push(p.clone()),
                        Geometry::MultiPolygon(mp) => polys.extend(mp.0.iter().cloned()),
                        _ => unreachable!(),
                    }
                }
                return geo_to_geometry_value(
                    &Geometry::MultiPolygon(MultiPolygon::new(polys)),
                    name,
                );
            }
            Err(incorrect_data(
                name,
                "heterogeneous GeometryCollection cannot be represented as a single Geometry",
            ))
        }
    }
}

/**
 * Wrap a `MultiPolygon<f64>` as a `Geometry` value: a single polygon becomes `Polygon`,
 * and zero or multiple polygons become `MultiPolygon`.
 */
pub(crate) fn multipolygon_to_geometry_value(mp: MultiPolygon<f64>) -> Value {
    if mp.0.len() == 1 {
        wrap_geometry(GeoKind::Polygon, polygon_to_value(&mp.0[0]))
    } else {
        wrap_geometry(GeoKind::MultiPolygon, multipolygon_to_value(&mp))
    }
}

fn check_finite_ls(ls: &LineString<f64>, name: &str) -> Result<()> {
    for c in &ls.0 {
        if !c.x.is_finite() || !c.y.is_finite() {
            return Err(incorrect_data(
                name,
                "geometry contains non-finite coordinates",
            ));
        }
    }
    Ok(())
}

fn check_finite_poly(poly: &Polygon<f64>, name: &str) -> Result<()> {
    check_finite_ls(poly.exterior(), name)?;
    for hole in poly.interiors() {
        check_finite_ls(hole, name)?;
    }
    Ok(())
}
