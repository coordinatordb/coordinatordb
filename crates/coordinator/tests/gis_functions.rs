/*!
 * End-to-end SQL integration tests for Phase 4A (GIS / Geospatial and H3 functions):
 * - Distances & metrics: `geo_distance`, `great_circle_distance`, `great_circle_angle`,
 *   `st_distance`, `st_area`, `polygon_area`, `st_perimeter`, `polygon_perimeter`, `st_length`
 * - Predicates: `point_in_polygon`, `point_in_ellipses`, `st_contains`, `st_within`,
 *   `st_intersects`, `st_disjoint`, `st_touches`, `st_is_valid`, `st_is_empty`
 * - Constructive & accessors: `st_x`, `st_y`, `st_centroid`, `st_envelope`,
 *   `st_convex_hull`, `polygon_convex_hull`, `st_intersection`, `polygons_intersection`,
 *   `st_union`, `polygons_union`, `st_difference`, `st_simplify`, `st_num_points`,
 *   `st_geometry_type`
 * - Formats & H3: `st_geom_from_wkt`, `st_as_wkt`, `st_geom_from_geojson`, `st_as_geojson`,
 *   `h3_lat_lng_to_cell`, `h3_cell_to_lat_lng`, `h3_cell_to_parent`, `h3_cell_to_children`,
 *   `h3_grid_disk`, `h3_grid_distance`, `h3_resolution`, `h3_is_valid`
 * - Storage integration (MemoryStore & ColumnStore), NULL propagation, case-insensitivity,
 *   `system.sql_functions` introspection, and error codes.
 */

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use coordinator::{Connection, ErrorCode, Value};

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "coordinator_4a_{label}_{}_{n}_{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }

    fn open(&self) -> Connection {
        Connection::open(&self.0).expect("open db")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn query_rows(db: &mut Connection, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql)
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"))
        .rows
}

fn scalar(db: &mut Connection, sql: &str) -> Value {
    let rows = query_rows(db, sql);
    assert_eq!(rows.len(), 1, "expected 1 row for `{sql}`");
    assert_eq!(rows[0].len(), 1, "expected 1 column for `{sql}`");
    rows[0][0].clone()
}

fn expect_err(db: &mut Connection, sql: &str, expected: ErrorCode) {
    let err = db
        .query(sql)
        .expect_err(&format!("expected {expected:?} for `{sql}`"));
    assert_eq!(
        err.error_code(),
        expected,
        "wrong error code for `{sql}`: {err}"
    );
}

fn f64_val(v: &Value) -> f64 {
    match v {
        Value::Float64(f) => *f,
        other => panic!("expected Float64, got {other:?}"),
    }
}

fn assert_close(got: f64, want: f64, tol: f64) {
    assert!(
        (got - want).abs() <= tol,
        "expected {want} +/- {tol}, got {got}"
    );
}

#[test]
fn distances_metrics_and_case_insensitivity() {
    let dir = TempDir::new("metrics");
    let mut db = dir.open();

    // Geodesic & great-circle distances (4-arg and 2-Point forms, mixed case).
    let rows = query_rows(
        &mut db,
        "SELECT
            geo_distance(37.6173, 55.7558, 30.3351, 59.9343),
            GEO_DISTANCE((37.6173, 55.7558)::Point, (30.3351, 59.9343)::Point),
            great_circle_distance(0, 0, 0, 1),
            GREAT_CIRCLE_ANGLE(0, 0, 90, 0),
            ST_Distance((0, 0)::Point, (3, 4)::Point)",
    );
    let r = &rows[0];
    assert_close(f64_val(&r[0]), 634_400.0, 2_000.0);
    assert_close(f64_val(&r[1]), f64_val(&r[0]), 1e-6);
    assert_close(f64_val(&r[2]), 111_195.0, 10.0);
    assert_close(f64_val(&r[3]), 90.0, 1e-9);
    assert_close(f64_val(&r[4]), 5.0, 1e-12);

    // Area, perimeter, length across Polygon, Ring, LineString.
    let rows = query_rows(
        &mut db,
        "SELECT
            st_area([[(0,0),(4,0),(4,3),(0,3),(0,0)]]::Polygon),
            polygon_area([(0,0),(4,0),(4,3),(0,3)]),
            st_perimeter([[(0,0),(4,0),(4,3),(0,3),(0,0)]]::Polygon),
            polygon_perimeter([(0,0),(4,0),(4,3),(0,3)]),
            st_length([(0,0),(3,4),(3,5)]::LineString),
            st_length([[(0,0),(4,0),(4,3),(0,3),(0,0)]]::Polygon)",
    );
    let r = &rows[0];
    assert_close(f64_val(&r[0]), 12.0, 1e-12);
    assert_close(f64_val(&r[1]), 12.0, 1e-12);
    assert_close(f64_val(&r[2]), 14.0, 1e-12);
    assert_close(f64_val(&r[3]), 14.0, 1e-12);
    assert_close(f64_val(&r[4]), 6.0, 1e-12);
    assert_close(f64_val(&r[5]), 0.0, 1e-12);
}

#[test]
fn predicates_spatial_joins_and_storage_engines() {
    let dir = TempDir::new("predicates");
    let mut db = dir.open();

    // ColumnStore table with Point and Polygon columns.
    db.query(
        "CREATE TABLE zones (
            zone_id UInt32,
            name String,
            area Polygon
        ) ENGINE = ColumnStore ORDER BY zone_id",
    )
    .unwrap();
    db.query(
        "INSERT INTO zones VALUES
            (1, 'west', [[(0, 0), (10, 0), (10, 10), (0, 10), (0, 0)]]),
            (2, 'east', [[(10, 0), (20, 0), (20, 10), (10, 10), (10, 0)]])",
    )
    .unwrap();

    // MemoryStore table with Point and Geometry columns.
    db.query(
        "CREATE TABLE sensors (
            id UInt32,
            loc Point,
            shape Geometry
        ) ENGINE = MemoryStore",
    )
    .unwrap();
    db.query(
        "INSERT INTO sensors VALUES
            (1, (5, 5), st_geom_from_wkt('POINT(5 5)')),
            (2, (15, 5), st_geom_from_wkt('POINT(15 5)')),
            (3, (10, 5), NULL)",
    )
    .unwrap();

    // Spatial join using st_contains.
    let rows = query_rows(
        &mut db,
        "SELECT s.id, z.name
         FROM sensors AS s
         INNER JOIN zones AS z ON st_contains(z.area, s.loc) = 1
         ORDER BY s.id",
    );
    assert_eq!(
        rows,
        vec![
            vec![Value::UInt64(1), Value::string("west")],
            vec![Value::UInt64(2), Value::string("east")],
        ]
    );

    // Boundary point touches both zones, covered by point_in_polygon.
    let rows = query_rows(
        &mut db,
        "SELECT z.name,
                st_touches(z.area, (10, 5)::Point),
                st_within((10, 5)::Point, z.area),
                st_intersects(z.area, (10, 5)::Point),
                st_disjoint(z.area, (10, 5)::Point),
                point_in_polygon((10, 5), z.area)
         FROM zones AS z
         ORDER BY z.zone_id",
    );
    assert_eq!(
        rows,
        vec![
            vec![
                Value::string("west"),
                Value::UInt64(1),
                Value::UInt64(0),
                Value::UInt64(1),
                Value::UInt64(0),
                Value::UInt64(1),
            ],
            vec![
                Value::string("east"),
                Value::UInt64(1),
                Value::UInt64(0),
                Value::UInt64(1),
                Value::UInt64(0),
                Value::UInt64(1),
            ],
        ]
    );

    // NULL propagation on Geometry column.
    let rows = query_rows(
        &mut db,
        "SELECT id, st_x(shape), st_geometry_type(shape), st_is_empty(shape)
         FROM sensors ORDER BY id",
    );
    assert_eq!(
        rows[0],
        vec![
            Value::UInt64(1),
            Value::Float64(5.0),
            Value::string("Point"),
            Value::UInt64(0)
        ]
    );
    assert_eq!(
        rows[1],
        vec![
            Value::UInt64(2),
            Value::Float64(15.0),
            Value::string("Point"),
            Value::UInt64(0)
        ]
    );
    assert_eq!(
        rows[2],
        vec![Value::UInt64(3), Value::Null, Value::Null, Value::Null]
    );

    // point_in_ellipses and st_is_valid.
    assert_eq!(
        scalar(&mut db, "SELECT point_in_ellipses(0.5, 0.5, 0, 0, 1, 1)"),
        Value::UInt64(1)
    );
    assert_eq!(
        scalar(&mut db, "SELECT point_in_ellipses(2.0, 2.0, 0, 0, 1, 1)"),
        Value::UInt64(0)
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT st_is_valid([[(0,0),(2,2),(2,0),(0,2),(0,0)]]::Polygon)"
        ),
        Value::UInt64(0)
    );
    assert_eq!(
        scalar(&mut db, "SELECT st_is_empty([]::LineString)"),
        Value::UInt64(1)
    );
}

#[test]
fn constructive_wkt_and_geojson_sql() {
    let dir = TempDir::new("constructive");
    let mut db = dir.open();

    // WKT & GeoJSON round-trip and boolean operations.
    let rows = query_rows(
        &mut db,
        "WITH shapes AS (
            SELECT
                st_geom_from_wkt('POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))') AS a,
                st_geom_from_geojson('{\"type\":\"Polygon\",\"coordinates\":[[[1,0],[3,0],[3,2],[1,2],[1,0]]]}') AS b
         )
         SELECT
            st_area(st_intersection(a, b)),
            st_area(st_union(a, b)),
            st_area(st_difference(a, b)),
            polygon_area(polygons_intersection(a, b)),
            polygon_area(polygons_union(a, b)),
            st_x(st_centroid(a)),
            st_y(st_centroid(a)),
            st_area(st_envelope(st_union(a, b))),
            st_area(st_convex_hull(st_union(a, b))),
            polygon_area(polygon_convex_hull(st_union(a, b)))
         FROM shapes",
    );
    let r = &rows[0];
    assert_close(f64_val(&r[0]), 2.0, 1e-9);
    assert_close(f64_val(&r[1]), 6.0, 1e-9);
    assert_close(f64_val(&r[2]), 2.0, 1e-9);
    assert_close(f64_val(&r[3]), 2.0, 1e-9);
    assert_close(f64_val(&r[4]), 6.0, 1e-9);
    assert_close(f64_val(&r[5]), 1.0, 1e-9);
    assert_close(f64_val(&r[6]), 1.0, 1e-9);
    assert_close(f64_val(&r[7]), 6.0, 1e-9);
    assert_close(f64_val(&r[8]), 6.0, 1e-9);
    assert_close(f64_val(&r[9]), 6.0, 1e-9);

    // Simplify, num_points, geometry_type, as_wkt, as_geojson.
    assert_eq!(
        scalar(
            &mut db,
            "SELECT st_num_points(st_simplify([(0,0),(1,0.02),(2,0)]::LineString, 0.1))"
        ),
        Value::UInt64(2)
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT st_as_wkt(st_geom_from_geojson(st_as_geojson((4.5, 5.5)::Point)))"
        ),
        Value::string("POINT(4.5 5.5)")
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT st_geometry_type([(0,0),(1,0),(1,1)]::Ring)"
        ),
        Value::string("Ring")
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT st_geometry_type([(0,0),(1,1)]::MultiPoint)"
        ),
        Value::string("MultiPoint")
    );
}

#[test]
fn h3_sql_workflow_and_errors() {
    let dir = TempDir::new("h3");
    let mut db = dir.open();

    db.query(
        "CREATE TABLE checkins (
            id UInt32,
            lat Float64,
            lng Float64
        ) ENGINE = ColumnStore ORDER BY id",
    )
    .unwrap();
    db.query(
        "INSERT INTO checkins VALUES
            (1, 52.5200, 13.4050),
            (2, 52.5201, 13.4051),
            (3, 48.8566, 2.3522)",
    )
    .unwrap();

    // Group points by H3 parent cell at resolution 5: Berlin points share one cell, Paris another.
    let rows = query_rows(
        &mut db,
        "SELECT
            h3_cell_to_parent(h3_lat_lng_to_cell(lat, lng, 9), 5) AS h3_r5,
            count() AS cnt
         FROM checkins
         GROUP BY h3_r5
         ORDER BY cnt DESC",
    );
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][1], Value::UInt64(2));
    assert_eq!(rows[1][1], Value::UInt64(1));

    // Verify resolution, validity, children, disk, distance, and lat/lng round-trip.
    let rows = query_rows(
        &mut db,
        "WITH cell_row AS (SELECT h3_lat_lng_to_cell(52.52, 13.405, 7) AS c)
         SELECT
            h3_is_valid(c),
            h3_is_valid(12345),
            h3_resolution(c),
            length(h3_cell_to_children(c, 8)),
            length(h3_grid_disk(c, 1)),
            h3_grid_distance(c, c),
            h3_cell_to_lat_lng(c).1,
            h3_cell_to_lat_lng(c).2
         FROM cell_row",
    );
    let r = &rows[0];
    assert_eq!(r[0], Value::UInt64(1));
    assert_eq!(r[1], Value::UInt64(0));
    assert_eq!(r[2], Value::UInt64(7));
    assert_eq!(r[3], Value::UInt64(7));
    assert_eq!(r[4], Value::UInt64(7));
    assert_eq!(r[5], Value::Int64(0));
    assert_close(f64_val(&r[6]), 52.52, 0.05);
    assert_close(f64_val(&r[7]), 13.405, 0.05);

    // Error handling checks.
    expect_err(
        &mut db,
        "SELECT h3_lat_lng_to_cell(52.52, 13.405, 16)",
        ErrorCode::InvalidArgument,
    );
    expect_err(
        &mut db,
        "SELECT h3_resolution(0)",
        ErrorCode::InvalidArgument,
    );
    expect_err(
        &mut db,
        "SELECT h3_grid_disk(h3_lat_lng_to_cell(52.52, 13.405, 5), 10000)",
        ErrorCode::TooLargeArraySize,
    );
    expect_err(
        &mut db,
        "SELECT st_geom_from_wkt('INVALID(((')",
        ErrorCode::IncorrectData,
    );
    expect_err(
        &mut db,
        "SELECT st_geom_from_geojson('{\"type\":\"Unknown\"}')",
        ErrorCode::IncorrectData,
    );
    expect_err(
        &mut db,
        "SELECT st_x(st_geom_from_wkt('LINESTRING(0 0, 1 1)'))",
        ErrorCode::InvalidArgument,
    );
    expect_err(
        &mut db,
        "SELECT point_in_ellipses(0, 0, 0, 0, 1)",
        ErrorCode::WrongArgumentCount,
    );
}

#[test]
fn system_sql_functions_exposes_all_gis_functions() {
    let dir = TempDir::new("introspect");
    let mut db = dir.open();

    let count = scalar(
        &mut db,
        "SELECT count() FROM system.sql_functions WHERE function_categories = 'Geospatial'",
    );
    assert_eq!(count, Value::UInt64(44));
}
