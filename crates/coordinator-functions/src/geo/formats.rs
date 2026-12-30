/*!
 * WKT and GeoJSON serialization and parsing functions:
 * `st_geom_from_wkt`, `st_as_wkt`, `st_geom_from_geojson`, and `st_as_geojson`.
 */

use std::str::FromStr;

use coordinator_types::{DataType, GeoKind, Result, Value};
use geo::Geometry;
use geojson::{GeoJson, Geometry as GeoJsonGeometry, GeometryValue};
use wkt::{ToWkt, Wkt};

use crate::registry::{Arity, FunctionRegistry};
use crate::signature::{illegal_argument, is_string};

use super::convert::{GeoInputShape, geo_to_geometry_value};
use super::{GeoBody, add_geo, geo_body, incorrect_data};

/** Register WKT and GeoJSON conversion functions. */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    add_geo(
        reg,
        "st_geom_from_wkt",
        Arity::Exact(1),
        build_st_geom_from_wkt,
    );
    add_geo(reg, "st_as_wkt", Arity::Exact(1), build_st_as_wkt);
    add_geo(
        reg,
        "st_geom_from_geojson",
        Arity::Exact(1),
        build_st_geom_from_geojson,
    );
    add_geo(reg, "st_as_geojson", Arity::Exact(1), build_st_as_geojson);
}

/** Strip trailing NUL padding bytes from a `FixedString` payload while keeping `String` verbatim. */
fn strip_fixed_padding(bytes: &[u8], is_fixed: bool) -> &[u8] {
    if !is_fixed {
        return bytes;
    }
    let end = bytes.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
    &bytes[..end]
}

/**
 * `st_geom_from_wkt(text)` — parse a Well-Known Text (WKT) string into `Geometry`.
 *
 * # Errors
 *
 * `INCORRECT_DATA` when the input is not valid UTF-8, cannot be parsed as WKT,
 * contains non-finite coordinates, or represents a heterogeneous `GEOMETRYCOLLECTION`.
 */
fn build_st_geom_from_wkt(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    if !is_string(&args[0]) {
        return Err(illegal_argument(name, 0, &args[0]));
    }
    let is_fixed = matches!(args[0], DataType::FixedString(_));
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let bytes = vals[0]
                .as_bytes()
                .ok_or_else(|| incorrect_data(&fname, "expected string WKT input"))?;
            let bytes = strip_fixed_padding(bytes, is_fixed);
            let text = std::str::from_utf8(bytes)
                .map_err(|e| incorrect_data(&fname, format!("invalid UTF-8 in WKT: {e}")))?;
            if text.as_bytes().contains(&0) {
                return Err(incorrect_data(&fname, "invalid WKT: unexpected NUL byte"));
            }
            let parsed = Wkt::<f64>::from_str(text.trim())
                .map_err(|e| incorrect_data(&fname, format!("invalid WKT: {e}")))?;
            // `wkt`'s `TryFrom<Wkt<f64>>` maps `POINT EMPTY` to an empty `MultiPoint`
            // so `st_is_empty(st_geom_from_wkt('POINT EMPTY'))` returns `1`.
            let geom = Geometry::<f64>::try_from(parsed)
                .map_err(|e| incorrect_data(&fname, format!("unsupported WKT geometry: {e}")))?;
            geo_to_geometry_value(&geom, &fname)
        }),
        DataType::Geo(GeoKind::Geometry),
    ))
}

/** `st_as_wkt(g)` — format any geometry as Well-Known Text (WKT). */
fn build_st_as_wkt(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let shape = GeoInputShape::from_type(&args[0], false, name, 0)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let (_, g) = shape.to_geo(&vals[0], &fname)?;
            Ok(Value::string(g.wkt_string()))
        }),
        DataType::String,
    ))
}

/**
 * `st_geom_from_geojson(text)` — parse a GeoJSON Geometry, Feature, or homogeneous
 * FeatureCollection string into `Geometry`.
 *
 * # Errors
 *
 * `INCORRECT_DATA` when the input is not valid UTF-8, invalid GeoJSON, contains
 * non-finite coordinates, or represents a heterogeneous collection.
 */
fn build_st_geom_from_geojson(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    if !is_string(&args[0]) {
        return Err(illegal_argument(name, 0, &args[0]));
    }
    let is_fixed = matches!(args[0], DataType::FixedString(_));
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let bytes = vals[0]
                .as_bytes()
                .ok_or_else(|| incorrect_data(&fname, "expected string GeoJSON input"))?;
            let bytes = strip_fixed_padding(bytes, is_fixed);
            let text = std::str::from_utf8(bytes)
                .map_err(|e| incorrect_data(&fname, format!("invalid UTF-8 in GeoJSON: {e}")))?;
            let parsed: GeoJson = text
                .parse()
                .map_err(|e| incorrect_data(&fname, format!("invalid GeoJSON: {e}")))?;
            match parsed {
                GeoJson::Geometry(g) => {
                    let geom = Geometry::<f64>::try_from(g).map_err(|e| {
                        incorrect_data(&fname, format!("invalid GeoJSON geometry: {e}"))
                    })?;
                    geo_to_geometry_value(&geom, &fname)
                }
                GeoJson::Feature(f) => match f.geometry {
                    Some(g) => {
                        let geom = Geometry::<f64>::try_from(g).map_err(|e| {
                            incorrect_data(&fname, format!("invalid GeoJSON feature geometry: {e}"))
                        })?;
                        geo_to_geometry_value(&geom, &fname)
                    }
                    None => Ok(Value::Null),
                },
                GeoJson::FeatureCollection(fc) => {
                    let geom = Geometry::<f64>::try_from(fc).map_err(|e| {
                        incorrect_data(
                            &fname,
                            format!("invalid GeoJSON FeatureCollection geometry: {e}"),
                        )
                    })?;
                    geo_to_geometry_value(&geom, &fname)
                }
            }
        }),
        DataType::Geo(GeoKind::Geometry),
    ))
}

/** `st_as_geojson(g)` — format any geometry as an RFC 7946 GeoJSON Geometry string. */
fn build_st_as_geojson(name: &str, args: &[DataType]) -> Result<(GeoBody, DataType)> {
    let shape = GeoInputShape::from_type(&args[0], false, name, 0)?;
    let fname: Box<str> = name.into();
    Ok((
        geo_body(move |vals| {
            let (_, g) = shape.to_geo(&vals[0], &fname)?;
            let gj = GeoJsonGeometry::new(GeometryValue::from(&g));
            Ok(Value::string(gj.to_string()))
        }),
        DataType::String,
    ))
}

#[cfg(test)]
mod tests {
    use coordinator_types::{ErrorCode, GeoKind, Value};

    use crate::geo::convert::wrap_geometry;
    use crate::testing::{call, column};

    fn padded(text: &str, width: usize) -> Value {
        let mut bytes = text.as_bytes().to_vec();
        bytes.resize(width, 0);
        Value::String(bytes.into_boxed_slice())
    }

    #[test]
    fn fixed_string_wkt_and_geojson_trim_trailing_nul_padding() {
        let expected = wrap_geometry(
            GeoKind::Point,
            Value::Tuple(Box::new([Value::Float64(1.0), Value::Float64(2.0)])),
        );
        for ty in [
            "FixedString(24)",
            "Nullable(FixedString(24))",
            "LowCardinality(FixedString(24))",
        ] {
            let (val, _) =
                call("st_geom_from_wkt", &[column(ty, padded("POINT(1 2)", 24))]).unwrap();
            assert_eq!(val, expected, "WKT failed for {ty}");
        }

        let geojson = r#"{"type":"Point","coordinates":[1,2]}"#;
        for ty in [
            "FixedString(64)",
            "Nullable(FixedString(64))",
            "LowCardinality(FixedString(64))",
        ] {
            let (val, _) =
                call("st_geom_from_geojson", &[column(ty, padded(geojson, 64))]).unwrap();
            assert_eq!(val, expected, "GeoJSON failed for {ty}");
        }

        // Plain String values do not silently strip explicit trailing NUL bytes.
        let err = call(
            "st_geom_from_wkt",
            &[column("String", padded("POINT(1 2)", 16))],
        )
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::IncorrectData);

        let err = call(
            "st_geom_from_geojson",
            &[column("String", padded(geojson, 48))],
        )
        .unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::IncorrectData);
    }
}
