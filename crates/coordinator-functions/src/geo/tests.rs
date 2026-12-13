/*! Unit tests for all 44 geospatial and H3 scalar functions. */

use coordinator_types::{DataType, ErrorCode, GeoKind, Value};

use crate::geo::convert::wrap_geometry;
use crate::testing::{Arg, call, column, s};

fn pt(x: f64, y: f64) -> Value {
    Value::Tuple(Box::new([Value::Float64(x), Value::Float64(y)]))
}

fn ring_val(coords: &[(f64, f64)]) -> Value {
    Value::Array(coords.iter().map(|&(x, y)| pt(x, y)).collect())
}

fn poly_val(rings: &[&[(f64, f64)]]) -> Value {
    Value::Array(rings.iter().map(|r| ring_val(r)).collect())
}

fn mpoly_val(polys: &[&[&[(f64, f64)]]]) -> Value {
    Value::Array(polys.iter().map(|p| poly_val(p)).collect())
}

fn f64_of(v: &Value) -> f64 {
    match v {
        Value::Float64(f) => *f,
        other => panic!("expected Float64, got {other:?}"),
    }
}

fn u64_of(v: &Value) -> u64 {
    match v {
        Value::UInt64(n) => *n,
        other => panic!("expected UInt64, got {other:?}"),
    }
}

fn assert_close(got: f64, want: f64, tol: f64) {
    assert!(
        (got - want).abs() <= tol,
        "expected {want} +/- {tol}, got {got}"
    );
}

#[test]
fn geographic_distances_and_angles() {
    // Moscow (37.6173, 55.7558) -> Saint Petersburg (30.3351, 59.9343) ~634 km.
    let (d_geo, t) = call(
        "geo_distance",
        &[
            column("Float64", Value::Float64(37.6173)),
            column("Float64", Value::Float64(55.7558)),
            column("Float64", Value::Float64(30.3351)),
            column("Float64", Value::Float64(59.9343)),
        ],
    )
    .unwrap();
    assert_eq!(t, DataType::Float64);
    assert_close(f64_of(&d_geo), 634_400.0, 2_000.0);

    // Same via 2-Point overload.
    let (d_pts, _) = call(
        "GEO_DISTANCE",
        &[
            column("Point", pt(37.6173, 55.7558)),
            column("Point", pt(30.3351, 59.9343)),
        ],
    )
    .unwrap();
    assert_close(f64_of(&d_pts), f64_of(&d_geo), 1e-6);

    // Great-circle distance along 1 degree of meridian ~111,195 m.
    let (d_gc, _) = call(
        "great_circle_distance",
        &[
            column("Float64", Value::Float64(0.0)),
            column("Float64", Value::Float64(0.0)),
            column("Float64", Value::Float64(0.0)),
            column("Float64", Value::Float64(1.0)),
        ],
    )
    .unwrap();
    assert_close(f64_of(&d_gc), 111_195.0, 10.0);

    // Great-circle angle: 90 degrees along equator, 180 degrees antipodal, 0 identical.
    let (ang90, _) = call(
        "great_circle_angle",
        &[
            column("Point", pt(0.0, 0.0)),
            column("Point", pt(90.0, 0.0)),
        ],
    )
    .unwrap();
    assert_close(f64_of(&ang90), 90.0, 1e-9);

    let (ang180, _) = call(
        "great_circle_angle",
        &[
            column("Float64", Value::Float64(0.0)),
            column("Float64", Value::Float64(0.0)),
            column("Float64", Value::Float64(180.0)),
            column("Float64", Value::Float64(0.0)),
        ],
    )
    .unwrap();
    assert_close(f64_of(&ang180), 180.0, 1e-9);

    // Out-of-range latitude fails with InvalidArgument.
    let err = call(
        "geo_distance",
        &[
            column("Float64", Value::Float64(0.0)),
            column("Float64", Value::Float64(95.0)),
            column("Float64", Value::Float64(0.0)),
            column("Float64", Value::Float64(0.0)),
        ],
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::InvalidArgument);
}

#[test]
fn planar_distance_area_perimeter_and_length() {
    let (d, _) = call(
        "st_distance",
        &[column("Point", pt(0.0, 0.0)), column("Point", pt(3.0, 4.0))],
    )
    .unwrap();
    assert_close(f64_of(&d), 5.0, 1e-12);

    // 4x3 rectangle with 1x1 hole: area = 11, perimeter = 14 + 4 = 18.
    let rect_with_hole = poly_val(&[
        &[(0.0, 0.0), (4.0, 0.0), (4.0, 3.0), (0.0, 3.0), (0.0, 0.0)],
        &[(1.0, 1.0), (2.0, 1.0), (2.0, 2.0), (1.0, 2.0), (1.0, 1.0)],
    ]);
    let (a1, _) = call("st_area", &[column("Polygon", rect_with_hole.clone())]).unwrap();
    let (a2, _) = call("polygon_area", &[column("Polygon", rect_with_hole.clone())]).unwrap();
    assert_close(f64_of(&a1), 11.0, 1e-12);
    assert_close(f64_of(&a2), 11.0, 1e-12);

    let (p1, _) = call("st_perimeter", &[column("Polygon", rect_with_hole.clone())]).unwrap();
    let (p2, _) = call("polygon_perimeter", &[column("Polygon", rect_with_hole)]).unwrap();
    assert_close(f64_of(&p1), 18.0, 1e-12);
    assert_close(f64_of(&p2), 18.0, 1e-12);

    // Ring area/perimeter/length.
    let unit_ring = ring_val(&[(0.0, 0.0), (2.0, 0.0), (2.0, 2.0), (0.0, 2.0)]);
    let (ra, _) = call("polygon_area", &[column("Ring", unit_ring.clone())]).unwrap();
    let (rp, _) = call("st_perimeter", &[column("Ring", unit_ring.clone())]).unwrap();
    let (rl, _) = call("st_length", &[column("Ring", unit_ring)]).unwrap();
    assert_close(f64_of(&ra), 4.0, 1e-12);
    assert_close(f64_of(&rp), 8.0, 1e-12);
    assert_close(f64_of(&rl), 8.0, 1e-12);

    // LineString length = 6, area = 0, perimeter = 0.
    let ls = ring_val(&[(0.0, 0.0), (3.0, 4.0), (3.0, 5.0)]);
    let (ll, _) = call("st_length", &[column("LineString", ls.clone())]).unwrap();
    let (la, _) = call("st_area", &[column("LineString", ls.clone())]).unwrap();
    let (lp, _) = call("st_perimeter", &[column("LineString", ls)]).unwrap();
    assert_close(f64_of(&ll), 6.0, 1e-12);
    assert_close(f64_of(&la), 0.0, 1e-12);
    assert_close(f64_of(&lp), 0.0, 1e-12);
}

#[test]
fn predicates_and_ellipses() {
    let square = poly_val(&[&[(0.0, 0.0), (4.0, 0.0), (4.0, 4.0), (0.0, 4.0), (0.0, 0.0)]]);
    let outer = ring_val(&[(0.0, 0.0), (4.0, 0.0), (4.0, 4.0), (0.0, 4.0)]);
    let hole = ring_val(&[(1.0, 1.0), (3.0, 1.0), (3.0, 3.0), (1.0, 3.0)]);

    // Inside, on boundary, outside, and inside hole.
    let (inside, _) = call(
        "point_in_polygon",
        &[
            column("Point", pt(0.5, 0.5)),
            column("Polygon", square.clone()),
        ],
    )
    .unwrap();
    assert_eq!(u64_of(&inside), 1);

    let (boundary, _) = call(
        "point_in_polygon",
        &[
            column("Point", pt(0.0, 2.0)),
            column("Polygon", square.clone()),
        ],
    )
    .unwrap();
    assert_eq!(u64_of(&boundary), 1);

    let (in_hole, _) = call(
        "point_in_polygon",
        &[
            column("Point", pt(2.0, 2.0)),
            column("Ring", outer.clone()),
            column("Ring", hole.clone()),
        ],
    )
    .unwrap();
    assert_eq!(u64_of(&in_hole), 0);

    let (in_frame, _) = call(
        "point_in_polygon",
        &[
            column("Point", pt(0.5, 2.0)),
            column("Ring", outer),
            column("Ring", hole),
        ],
    )
    .unwrap();
    assert_eq!(u64_of(&in_frame), 1);

    // point_in_ellipses: 2 ellipses, matches second.
    let (in_e, _) = call(
        "point_in_ellipses",
        &[
            column("Float64", Value::Float64(10.0)),
            column("Float64", Value::Float64(0.5)),
            column("Float64", Value::Float64(0.0)),
            column("Float64", Value::Float64(0.0)),
            column("Float64", Value::Float64(1.0)),
            column("Float64", Value::Float64(1.0)),
            column("Float64", Value::Float64(10.0)),
            column("Float64", Value::Float64(0.0)),
            column("Float64", Value::Float64(2.0)),
            column("Float64", Value::Float64(1.0)),
        ],
    )
    .unwrap();
    assert_eq!(u64_of(&in_e), 1);

    // Wrong arity (7 args is not 2 + 4k).
    let err = call(
        "point_in_ellipses",
        &[
            column("Float64", Value::Float64(0.0)),
            column("Float64", Value::Float64(0.0)),
            column("Float64", Value::Float64(0.0)),
            column("Float64", Value::Float64(0.0)),
            column("Float64", Value::Float64(1.0)),
            column("Float64", Value::Float64(1.0)),
            column("Float64", Value::Float64(1.0)),
        ],
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::WrongArgumentCount);

    // OGC topological relations.
    let (c, _) = call(
        "st_contains",
        &[
            column("Polygon", square.clone()),
            column("Point", pt(2.0, 2.0)),
        ],
    )
    .unwrap();
    assert_eq!(u64_of(&c), 1);
    let (w, _) = call(
        "st_within",
        &[
            column("Point", pt(2.0, 2.0)),
            column("Polygon", square.clone()),
        ],
    )
    .unwrap();
    assert_eq!(u64_of(&w), 1);
    let (t, _) = call(
        "st_touches",
        &[
            column("Polygon", square.clone()),
            column("Point", pt(0.0, 2.0)),
        ],
    )
    .unwrap();
    assert_eq!(u64_of(&t), 1);
    let (disj, _) = call(
        "st_disjoint",
        &[
            column("Polygon", square.clone()),
            column("Point", pt(9.0, 9.0)),
        ],
    )
    .unwrap();
    assert_eq!(u64_of(&disj), 1);
    let (inter, _) = call(
        "st_intersects",
        &[
            column("Polygon", square.clone()),
            column("Point", pt(9.0, 9.0)),
        ],
    )
    .unwrap();
    assert_eq!(u64_of(&inter), 0);

    let (valid, _) = call("st_is_valid", &[column("Polygon", square)]).unwrap();
    assert_eq!(u64_of(&valid), 1);

    // Self-intersecting bowtie polygon is invalid.
    let bowtie = poly_val(&[&[(0.0, 0.0), (2.0, 2.0), (2.0, 0.0), (0.0, 2.0), (0.0, 0.0)]]);
    let (inv, _) = call("st_is_valid", &[column("Polygon", bowtie)]).unwrap();
    assert_eq!(u64_of(&inv), 0);

    let (empty, _) = call(
        "st_is_empty",
        &[column("Polygon", Value::Array(Box::new([])))],
    )
    .unwrap();
    assert_eq!(u64_of(&empty), 1);
}

#[test]
fn constructive_operations_and_accessors() {
    let (x, _) = call("st_x", &[column("Point", pt(13.4, 52.5))]).unwrap();
    let (y, _) = call("st_y", &[column("Point", pt(13.4, 52.5))]).unwrap();
    assert_close(f64_of(&x), 13.4, 1e-12);
    assert_close(f64_of(&y), 52.5, 1e-12);

    // Distinct GeoKinds sharing Array(Point) storage keep their exact type name.
    for (kind_name, val) in [
        ("Ring", ring_val(&[(0.0, 0.0), (1.0, 0.0), (1.0, 1.0)])),
        ("LineString", ring_val(&[(0.0, 0.0), (1.0, 1.0)])),
        ("MultiPoint", ring_val(&[(0.0, 0.0), (1.0, 1.0)])),
    ] {
        let (gt, ty) = call("st_geometry_type", &[column(kind_name, val)]).unwrap();
        assert_eq!(ty, DataType::String);
        assert_eq!(gt, Value::string(kind_name));
    }

    let p1 = poly_val(&[&[(0.0, 0.0), (2.0, 0.0), (2.0, 2.0), (0.0, 2.0), (0.0, 0.0)]]);
    let p2 = poly_val(&[&[(1.0, 0.0), (3.0, 0.0), (3.0, 2.0), (1.0, 2.0), (1.0, 0.0)]]);

    // Centroid of [0,2]x[0,2] is (1,1).
    let (cent, cent_ty) = call("st_centroid", &[column("Polygon", p1.clone())]).unwrap();
    assert_eq!(cent_ty.to_string(), "Nullable(Point)");
    assert_eq!(cent, pt(1.0, 1.0));

    // Empty polygon centroid is NULL.
    let (empty_cent, _) = call(
        "st_centroid",
        &[column("Polygon", Value::Array(Box::new([])))],
    )
    .unwrap();
    assert!(empty_cent.is_null());

    // Boolean ops: intersection area = 2, union area = 6, difference area = 2.
    let (inter, inter_ty) = call(
        "st_intersection",
        &[column("Polygon", p1.clone()), column("Polygon", p2.clone())],
    )
    .unwrap();
    assert_eq!(inter_ty, DataType::Geo(GeoKind::Geometry));
    let (ia, _) = call("st_area", &[column("Geometry", inter)]).unwrap();
    assert_close(f64_of(&ia), 2.0, 1e-9);

    let (mp_inter, mp_ty) = call(
        "polygons_intersection",
        &[column("Polygon", p1.clone()), column("Polygon", p2.clone())],
    )
    .unwrap();
    assert_eq!(mp_ty, DataType::Geo(GeoKind::MultiPolygon));
    let (mp_ia, _) = call("polygon_area", &[column("MultiPolygon", mp_inter)]).unwrap();
    assert_close(f64_of(&mp_ia), 2.0, 1e-9);

    let (uni, _) = call(
        "st_union",
        &[column("Polygon", p1.clone()), column("Polygon", p2.clone())],
    )
    .unwrap();
    let (ua, _) = call("st_area", &[column("Geometry", uni)]).unwrap();
    assert_close(f64_of(&ua), 6.0, 1e-9);

    let (mp_uni, _) = call(
        "polygons_union",
        &[column("Polygon", p1.clone()), column("Polygon", p2.clone())],
    )
    .unwrap();
    let (mp_ua, _) = call("polygon_area", &[column("MultiPolygon", mp_uni)]).unwrap();
    assert_close(f64_of(&mp_ua), 6.0, 1e-9);

    let (diff, _) = call(
        "st_difference",
        &[column("Polygon", p1.clone()), column("Polygon", p2)],
    )
    .unwrap();
    let (da, _) = call("st_area", &[column("Geometry", diff)]).unwrap();
    assert_close(f64_of(&da), 2.0, 1e-9);

    // Envelope & convex hull.
    let ls = ring_val(&[(0.0, 0.0), (1.0, 0.05), (2.0, 0.0)]);
    let (env, _) = call("st_envelope", &[column("LineString", ls.clone())]).unwrap();
    let (ea, _) = call("st_area", &[column("Geometry", env)]).unwrap();
    assert_close(f64_of(&ea), 0.1, 1e-12);

    let (simp, simp_ty) = call(
        "st_simplify",
        &[
            column("LineString", ls),
            column("Float64", Value::Float64(0.1)),
        ],
    )
    .unwrap();
    assert_eq!(simp_ty, DataType::Geo(GeoKind::LineString));
    let (npts, _) = call("st_num_points", &[column("LineString", simp)]).unwrap();
    assert_eq!(u64_of(&npts), 2);

    let concave = poly_val(&[&[
        (0.0, 0.0),
        (2.0, 0.0),
        (1.0, 0.5),
        (2.0, 2.0),
        (0.0, 2.0),
        (0.0, 0.0),
    ]]);
    let (ch, _) = call("st_convex_hull", &[column("Polygon", concave.clone())]).unwrap();
    let (cha, _) = call("st_area", &[column("Geometry", ch)]).unwrap();
    assert_close(f64_of(&cha), 4.0, 1e-9);

    let (pch, pch_ty) = call("polygon_convex_hull", &[column("Polygon", concave)]).unwrap();
    assert_eq!(pch_ty, DataType::Geo(GeoKind::Polygon));
    let (pcha, _) = call("polygon_area", &[column("Polygon", pch)]).unwrap();
    assert_close(f64_of(&pcha), 4.0, 1e-9);
}

#[test]
fn wkt_and_geojson_round_trip() {
    let (g, ty) = call("st_geom_from_wkt", &[s("POINT(1.5 2.5)")]).unwrap();
    assert_eq!(ty, DataType::Geo(GeoKind::Geometry));

    let (wkt_out, wkt_ty) = call("st_as_wkt", &[column("Geometry", g.clone())]).unwrap();
    assert_eq!(wkt_ty.to_string(), "Nullable(String)");
    assert_eq!(wkt_out, Value::string("POINT(1.5 2.5)"));

    let (gj_out, _) = call("st_as_geojson", &[column("Geometry", g)]).unwrap();
    let gj_str = std::str::from_utf8(gj_out.as_bytes().unwrap()).unwrap();
    assert!(gj_str.contains("\"Point\"") && gj_str.contains("1.5") && gj_str.contains("2.5"));

    let (g2, _) = call("st_geom_from_geojson", &[s(gj_str)]).unwrap();
    let (x, _) = call("st_x", &[column("Geometry", g2.clone())]).unwrap();
    let (y, _) = call("st_y", &[column("Geometry", g2)]).unwrap();
    assert_close(f64_of(&x), 1.5, 1e-12);
    assert_close(f64_of(&y), 2.5, 1e-12);

    // Feature GeoJSON also parses cleanly.
    let feat = r#"{"type":"Feature","properties":{"id":1},"geometry":{"type":"Polygon","coordinates":[[[0,0],[2,0],[2,2],[0,2],[0,0]]]}}"#;
    let (fg, _) = call("st_geom_from_geojson", &[s(feat)]).unwrap();
    let (fa, _) = call("st_area", &[column("Geometry", fg)]).unwrap();
    assert_close(f64_of(&fa), 4.0, 1e-12);

    // Malformed inputs fail with IncorrectData.
    assert_eq!(
        call("st_geom_from_wkt", &[s("NOT_WKT")])
            .unwrap_err()
            .error_code(),
        ErrorCode::IncorrectData
    );
    assert_eq!(
        call("st_geom_from_geojson", &[s("{bad")])
            .unwrap_err()
            .error_code(),
        ErrorCode::IncorrectData
    );
}

#[test]
fn h3_indexing_hierarchy_and_grid_ops() {
    let (cell_v, ty) = call(
        "h3_lat_lng_to_cell",
        &[
            column("Float64", Value::Float64(37.775938728915946)),
            column("Float64", Value::Float64(-122.41795063018799)),
            column("UInt8", Value::UInt64(9)),
        ],
    )
    .unwrap();
    assert_eq!(ty, DataType::UInt64);
    let cell = u64_of(&cell_v);
    assert_ne!(cell, 0);

    let (valid, _) = call("h3_is_valid", &[column("UInt64", Value::UInt64(cell))]).unwrap();
    assert_eq!(u64_of(&valid), 1);
    let (invalid, _) = call("h3_is_valid", &[column("UInt64", Value::UInt64(0))]).unwrap();
    assert_eq!(u64_of(&invalid), 0);

    let (res, res_ty) = call("h3_resolution", &[column("UInt64", Value::UInt64(cell))]).unwrap();
    assert_eq!(res_ty, DataType::UInt8);
    assert_eq!(u64_of(&res), 9);

    let (ll, _) = call(
        "h3_cell_to_lat_lng",
        &[column("UInt64", Value::UInt64(cell))],
    )
    .unwrap();
    let Value::Tuple(coords) = ll else {
        panic!("expected tuple");
    };
    assert_close(f64_of(&coords[0]), 37.7759, 0.01);
    assert_close(f64_of(&coords[1]), -122.4179, 0.01);

    let (parent_v, _) = call(
        "h3_cell_to_parent",
        &[
            column("UInt64", Value::UInt64(cell)),
            column("UInt8", Value::UInt64(7)),
        ],
    )
    .unwrap();
    let parent = u64_of(&parent_v);
    let (p_res, _) = call("h3_resolution", &[column("UInt64", Value::UInt64(parent))]).unwrap();
    assert_eq!(u64_of(&p_res), 7);

    let (children_v, _) = call(
        "h3_cell_to_children",
        &[
            column("UInt64", Value::UInt64(parent)),
            column("UInt8", Value::UInt64(8)),
        ],
    )
    .unwrap();
    let Value::Array(children) = children_v else {
        panic!("expected array");
    };
    assert_eq!(children.len(), 7);

    let (disk_v, _) = call(
        "h3_grid_disk",
        &[
            column("UInt64", Value::UInt64(cell)),
            column("UInt32", Value::UInt64(1)),
        ],
    )
    .unwrap();
    let Value::Array(disk) = disk_v else {
        panic!("expected array");
    };
    assert_eq!(disk.len(), 7);

    // Distance to self = 0, to a ring-1 neighbor = 1.
    let neighbor = disk.iter().map(u64_of).find(|&c| c != cell).unwrap();
    let (d0, _) = call(
        "h3_grid_distance",
        &[
            column("UInt64", Value::UInt64(cell)),
            column("UInt64", Value::UInt64(cell)),
        ],
    )
    .unwrap();
    assert_eq!(d0, Value::Int64(0));
    let (d1, _) = call(
        "h3_grid_distance",
        &[
            column("UInt64", Value::UInt64(cell)),
            column("UInt64", Value::UInt64(neighbor)),
        ],
    )
    .unwrap();
    assert_eq!(d1, Value::Int64(1));

    // Guardrail: huge children expansion rejects with TooLargeArraySize.
    let (res0_v, _) = call(
        "h3_cell_to_parent",
        &[
            column("UInt64", Value::UInt64(cell)),
            column("UInt8", Value::UInt64(0)),
        ],
    )
    .unwrap();
    let err = call(
        "h3_cell_to_children",
        &[column("UInt64", res0_v), column("UInt8", Value::UInt64(15))],
    )
    .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::TooLargeArraySize);
}

#[test]
fn null_and_geometry_variant_propagation() {
    // NULL Geometry propagates cleanly to NULL.
    let (v, ty) = call("st_area", &[column("Geometry", Value::Null)]).unwrap();
    assert_eq!(ty.to_string(), "Nullable(Float64)");
    assert!(v.is_null());

    // NULL literal propagates to Nullable(Nothing).
    let (v_null, ty_null) = call(
        "st_x",
        &[Arg {
            ty: DataType::from_name("Nullable(Nothing)").unwrap(),
            value: Value::Null,
            constant: true,
        }],
    )
    .unwrap();
    assert_eq!(ty_null.to_string(), "Nullable(Nothing)");
    assert!(v_null.is_null());

    // MultiPolygon wrapped in Geometry.
    let mp = mpoly_val(&[
        &[&[(0.0, 0.0), (1.0, 0.0), (1.0, 1.0), (0.0, 1.0), (0.0, 0.0)]],
        &[&[(2.0, 0.0), (4.0, 0.0), (4.0, 2.0), (2.0, 2.0), (2.0, 0.0)]],
    ]);
    let wrapped = wrap_geometry(GeoKind::MultiPolygon, mp);
    let (area, _) = call("st_area", &[column("Geometry", wrapped)]).unwrap();
    assert_close(f64_of(&area), 5.0, 1e-12);
}
