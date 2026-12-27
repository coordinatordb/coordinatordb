/*! Embedded function documentation generated from the project catalog. */
/** Documentation shared by a function and, where native, its aliases. */
#[derive(Debug)]
pub struct FunctionDocumentation {
    pub description: &'static str,
    pub syntax: &'static str,
    pub arguments: &'static str,
    pub parameters: &'static str,
    pub returned_value: &'static str,
    pub examples: &'static str,
    pub introduced_in: &'static str,
    pub categories: &'static str,
    pub deterministic: Option<bool>,
    pub higher_order: Option<bool>,
}

/** Empty cells for functions without public documentation. */
#[allow(dead_code)]
pub static EMPTY_DOCUMENTATION: FunctionDocumentation = FunctionDocumentation {
    description: r#""#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#""#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_VERSION: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the running CoordinatorDB release version string."#,
    syntax: r#"version()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"CoordinatorDB version string. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT version();
```"#,
    introduced_in: r#"0.1.22"#,
    categories: r#"Other"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_CURRENT_USER: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the authenticated user name of the current session (or `'default'` when authentication is not configured)."#,
    syntax: r#"current_user()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Current session user name. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT current_user();
```"#,
    introduced_in: r#"0.1.22"#,
    categories: r#"Other"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_CURRENT_ROLES: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the sorted list of role names currently active for the authenticated user in this session (reflecting `SET ROLE` and transitive role inheritance)."#,
    syntax: r#"current_roles()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Sorted array of active role names. [`Array(String)`](/reference/data-types/array)"#,
    examples: r#"```sql
SELECT current_roles();
```"#,
    introduced_in: r#"0.1.39"#,
    categories: r#"Other"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_UPTIME: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the number of whole seconds elapsed since the CoordinatorDB server or engine instance started, captured once per statement."#,
    syntax: r#"uptime()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Elapsed uptime in seconds. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"```sql
SELECT uptime();
```"#,
    introduced_in: r#"0.1.22"#,
    categories: r#"Other"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_HOST_NAME: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the operating-system hostname of the node executing the query."#,
    syntax: r#"host_name()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Server hostname string. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT host_name();
```"#,
    introduced_in: r#"0.1.22"#,
    categories: r#"Other"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_CURRENT_SCHEMA: FunctionDocumentation = FunctionDocumentation {
    description: r#"Alias for `current_database()`. Returns the active database name for the current session."#,
    syntax: r#"current_schema()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Current database name. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT current_schema();
```"#,
    introduced_in: r#"0.1.22"#,
    categories: r#"Other"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_DATABASE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Alias for `current_database()`. Returns the active database name for the current session."#,
    syntax: r#"database()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Current database name. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT database();
```"#,
    introduced_in: r#"0.1.22"#,
    categories: r#"Other"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_CONNECTION_ID: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the unique UUIDv4 identifier of the active client connection (matching `system.client_connections.connection_id`) or embedded session."#,
    syntax: r#"connection_id()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Connection identifier. [`UUID`](/reference/data-types/uuid)"#,
    examples: r#"```sql
SELECT connection_id();
```"#,
    introduced_in: r#"0.1.22"#,
    categories: r#"Other"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_CURRVAL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the value most recently obtained by `nextval` for the named sequence in the current session."#,
    syntax: r#"currval(sequence_name)"#,
    arguments: r#"- `sequence_name` — Sequence name (`'seq'` or `'db.seq'`)."#,
    parameters: r#""#,
    returned_value: r#"The most recent sequence value in this session."#,
    examples: r#"```sql
SELECT nextval('order_id_seq'), currval('order_id_seq');
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Sequences"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_LASTVAL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the value most recently obtained by `nextval` from any sequence in the current session."#,
    syntax: r#"lastval()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"The most recent sequence value returned by `nextval` in this session."#,
    examples: r#"```sql
SELECT nextval('order_id_seq');
SELECT lastval();
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Sequences"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_NEXTVAL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Advances the named sequence and returns its next value. Sequence advances are durable and are not rolled back on transaction ROLLBACK."#,
    syntax: r#"nextval(sequence_name)"#,
    arguments: r#"- `sequence_name` — Sequence name (`'seq'` or `'db.seq'`)."#,
    parameters: r#""#,
    returned_value: r#"The next integer value generated by the sequence."#,
    examples: r#"```sql
CREATE SEQUENCE order_id_seq START WITH 100 INCREMENT BY 1;
SELECT nextval('order_id_seq');
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Sequences"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_SETVAL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Sets the current counter value and optional `is_called` flag of the named sequence and returns the set value."#,
    syntax: r#"setval(sequence_name, value[, is_called])"#,
    arguments: r#"- `sequence_name` — Sequence name (`'seq'` or `'db.seq'`).
- `value` — New counter value within the sequence bounds.
- `is_called` — Optional boolean (default `true`): when `true`, the next `nextval` advances by `increment`; when `false`, the next `nextval` returns `value`."#,
    parameters: r#""#,
    returned_value: r#"The value that was set."#,
    examples: r#"```sql
SELECT setval('order_id_seq', 500, false);
SELECT nextval('order_id_seq');
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Sequences"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_GEO_DISTANCE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the WGS84 ellipsoidal geodesic distance in meters between two geographic points `(lon1, lat1)` and `(lon2, lat2)`."#,
    syntax: r#"geo_distance(lon1, lat1, lon2, lat2) | geo_distance(p1, p2)"#,
    arguments: r#"- `lon1, lat1, lon2, lat2` — Longitude in `[-180, 180]` and latitude in `[-90, 90]` in degrees.
- `p1, p2` — Two `Point` values or 2-element numeric tuples `(lon, lat)`."#,
    parameters: r#""#,
    returned_value: r#"Geodesic distance in meters as `Float64`."#,
    examples: r#"```sql
SELECT round(geo_distance(37.6173, 55.7558, 30.3351, 59.9343), 1);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_GREAT_CIRCLE_DISTANCE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the spherical great-circle (Haversine) distance in meters between two geographic points."#,
    syntax: r#"great_circle_distance(lon1, lat1, lon2, lat2) | great_circle_distance(p1, p2)"#,
    arguments: r#"- `lon1, lat1, lon2, lat2` — Longitude in `[-180, 180]` and latitude in `[-90, 90]` in degrees.
- `p1, p2` — Two `Point` values or 2-element numeric tuples `(lon, lat)`."#,
    parameters: r#""#,
    returned_value: r#"Spherical distance in meters as `Float64`."#,
    examples: r#"```sql
SELECT round(great_circle_distance(0, 0, 0, 1), 1);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_GREAT_CIRCLE_ANGLE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the central great-circle angle in degrees between two geographic points on the sphere."#,
    syntax: r#"great_circle_angle(lon1, lat1, lon2, lat2) | great_circle_angle(p1, p2)"#,
    arguments: r#"- `lon1, lat1, lon2, lat2` — Longitude in `[-180, 180]` and latitude in `[-90, 90]` in degrees.
- `p1, p2` — Two `Point` values or 2-element numeric tuples `(lon, lat)`."#,
    parameters: r#""#,
    returned_value: r#"Central angle in degrees in `[0, 180]` as `Float64`."#,
    examples: r#"```sql
SELECT great_circle_angle(0, 0, 90, 0);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_DISTANCE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the minimum planar Euclidean distance between two geometries."#,
    syntax: r#"st_distance(g1, g2)"#,
    arguments: r#"- `g1, g2` — Two geometries (`Point`, `Ring`, `LineString`, `MultiPoint`, `MultiLineString`, `Polygon`, `MultiPolygon`, `Geometry`, or raw coordinate tuples/arrays)."#,
    parameters: r#""#,
    returned_value: r#"Minimum Euclidean distance as `Float64` (`NaN` if either geometry is empty)."#,
    examples: r#"```sql
SELECT st_distance((0, 0)::Point, (3, 4)::Point);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_AREA: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the unsigned planar area of a geometry (`0` for points and lines)."#,
    syntax: r#"st_area(g)"#,
    arguments: r#"- `g` — Any geometry value."#,
    parameters: r#""#,
    returned_value: r#"Non-negative planar area as `Float64`."#,
    examples: r#"```sql
SELECT st_area([[(0, 0), (4, 0), (4, 3), (0, 3), (0, 0)]]::Polygon);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_POLYGON_AREA: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the unsigned planar area of a `Ring`, `Polygon`, `MultiPolygon`, or polygonal `Geometry`."#,
    syntax: r#"polygon_area(polygon)"#,
    arguments: r#"- `polygon` — A `Ring`, `Polygon`, `MultiPolygon`, polygonal `Geometry`, or nested coordinate array."#,
    parameters: r#""#,
    returned_value: r#"Non-negative planar area as `Float64`."#,
    examples: r#"```sql
SELECT polygon_area([(0, 0), (4, 0), (4, 3), (0, 3)]);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_PERIMETER: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the planar perimeter of a polygonal geometry (exterior plus interior rings; `0` for points and lines)."#,
    syntax: r#"st_perimeter(g)"#,
    arguments: r#"- `g` — Any geometry value."#,
    parameters: r#""#,
    returned_value: r#"Planar perimeter as `Float64`."#,
    examples: r#"```sql
SELECT st_perimeter([[(0, 0), (4, 0), (4, 3), (0, 3), (0, 0)]]::Polygon);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_POLYGON_PERIMETER: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the planar perimeter of a `Ring`, `Polygon`, `MultiPolygon`, or polygonal `Geometry`."#,
    syntax: r#"polygon_perimeter(polygon)"#,
    arguments: r#"- `polygon` — A `Ring`, `Polygon`, `MultiPolygon`, polygonal `Geometry`, or nested coordinate array."#,
    parameters: r#""#,
    returned_value: r#"Planar perimeter as `Float64`."#,
    examples: r#"```sql
SELECT polygon_perimeter([(0, 0), (4, 0), (4, 3), (0, 3)]);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_LENGTH: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the planar Euclidean length of a `LineString`, `MultiLineString`, or `Ring` (`0` for points and polygons)."#,
    syntax: r#"st_length(g)"#,
    arguments: r#"- `g` — Any geometry value."#,
    parameters: r#""#,
    returned_value: r#"Euclidean length as `Float64`."#,
    examples: r#"```sql
SELECT st_length([(0, 0), (3, 4), (3, 5)]::LineString);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_POINT_IN_POLYGON: FunctionDocumentation = FunctionDocumentation {
    description: r#"Tests whether a point lies inside or on the boundary of a polygon (and not strictly inside a hole)."#,
    syntax: r#"point_in_polygon(point, polygon) | point_in_polygon(point, outer_ring, hole1, ...)"#,
    arguments: r#"- `point` — A `Point`, 2-element numeric tuple, or `Geometry` holding a `Point`.
- `polygon` — A `Ring`, `Polygon`, `MultiPolygon`, polygonal `Geometry`, or outer ring followed by hole rings."#,
    parameters: r#""#,
    returned_value: r#"`1` if the point is covered by the polygon, `0` otherwise (`UInt8`)."#,
    examples: r#"```sql
SELECT point_in_polygon((0.5, 0.5), [(0, 0), (1, 0), (1, 1), (0, 1)]);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_POINT_IN_ELLIPSES: FunctionDocumentation = FunctionDocumentation {
    description: r#"Tests whether `(x, y)` lies inside or on the boundary of at least one axis-aligned ellipse."#,
    syntax: r#"point_in_ellipses(x, y, x0, y0, a0, b0[, x1, y1, a1, b1, ...])"#,
    arguments: r#"- `x, y` — Query point coordinates.
- `xi, yi, ai, bi` — Center and non-negative semi-axes of each ellipse."#,
    parameters: r#""#,
    returned_value: r#"`1` if the point lies in any ellipse, `0` otherwise (`UInt8`)."#,
    examples: r#"```sql
SELECT point_in_ellipses(1.0, 0.5, 0.0, 0.0, 2.0, 1.0);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_CONTAINS: FunctionDocumentation = FunctionDocumentation {
    description: r#"Tests the OGC DE-9IM `Contains` relation: whether `g1` completely contains `g2` with at least one point of `g2`'s interior in `g1`'s interior."#,
    syntax: r#"st_contains(g1, g2)"#,
    arguments: r#"- `g1, g2` — Two geometries."#,
    parameters: r#""#,
    returned_value: r#"`1` if `g1` contains `g2`, `0` otherwise (`UInt8`)."#,
    examples: r#"```sql
SELECT st_contains([[(0, 0), (2, 0), (2, 2), (0, 2), (0, 0)]]::Polygon, (1, 1)::Point);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_WITHIN: FunctionDocumentation = FunctionDocumentation {
    description: r#"Tests the OGC DE-9IM `Within` relation: whether `g1` lies completely inside `g2`."#,
    syntax: r#"st_within(g1, g2)"#,
    arguments: r#"- `g1, g2` — Two geometries."#,
    parameters: r#""#,
    returned_value: r#"`1` if `g1` is within `g2`, `0` otherwise (`UInt8`)."#,
    examples: r#"```sql
SELECT st_within((1, 1)::Point, [[(0, 0), (2, 0), (2, 2), (0, 2), (0, 0)]]::Polygon);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_INTERSECTS: FunctionDocumentation = FunctionDocumentation {
    description: r#"Tests whether two geometries share any point in common."#,
    syntax: r#"st_intersects(g1, g2)"#,
    arguments: r#"- `g1, g2` — Two geometries."#,
    parameters: r#""#,
    returned_value: r#"`1` if `g1` and `g2` intersect, `0` otherwise (`UInt8`)."#,
    examples: r#"```sql
SELECT st_intersects([(0, 0), (2, 2)]::LineString, [(0, 2), (2, 0)]::LineString);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_DISJOINT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Tests whether two geometries share no points in common (logical negation of `st_intersects`)."#,
    syntax: r#"st_disjoint(g1, g2)"#,
    arguments: r#"- `g1, g2` — Two geometries."#,
    parameters: r#""#,
    returned_value: r#"`1` if `g1` and `g2` are disjoint, `0` otherwise (`UInt8`)."#,
    examples: r#"```sql
SELECT st_disjoint((0, 0)::Point, (1, 1)::Point);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_TOUCHES: FunctionDocumentation = FunctionDocumentation {
    description: r#"Tests the OGC DE-9IM `Touches` relation: whether two geometries share at least one boundary point while their interiors do not intersect."#,
    syntax: r#"st_touches(g1, g2)"#,
    arguments: r#"- `g1, g2` — Two geometries."#,
    parameters: r#""#,
    returned_value: r#"`1` if `g1` and `g2` touch, `0` otherwise (`UInt8`)."#,
    examples: r#"```sql
SELECT st_touches([[(0, 0), (1, 0), (1, 1), (0, 1), (0, 0)]]::Polygon, (0, 0.5)::Point);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_IS_VALID: FunctionDocumentation = FunctionDocumentation {
    description: r#"Checks whether a geometry satisfies OGC Simple Features topological validity rules."#,
    syntax: r#"st_is_valid(g)"#,
    arguments: r#"- `g` — Any geometry value."#,
    parameters: r#""#,
    returned_value: r#"`1` if valid, `0` otherwise (`UInt8`)."#,
    examples: r#"```sql
SELECT st_is_valid([[(0, 0), (2, 0), (2, 2), (0, 2), (0, 0)]]::Polygon);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_IS_EMPTY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Checks whether a geometry contains zero coordinates."#,
    syntax: r#"st_is_empty(g)"#,
    arguments: r#"- `g` — Any geometry value."#,
    parameters: r#""#,
    returned_value: r#"`1` if empty, `0` otherwise (`UInt8`)."#,
    examples: r#"```sql
SELECT st_is_empty([]::Polygon);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_X: FunctionDocumentation = FunctionDocumentation {
    description: r#"Extracts the X (longitude) coordinate of a `Point`, 2-element numeric tuple, or `Geometry` holding a `Point`."#,
    syntax: r#"st_x(point)"#,
    arguments: r#"- `point` — A `Point`, 2-element numeric tuple, or `Geometry` holding a `Point`."#,
    parameters: r#""#,
    returned_value: r#"X coordinate as `Float64`."#,
    examples: r#"```sql
SELECT st_x((13.4, 52.5)::Point);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_Y: FunctionDocumentation = FunctionDocumentation {
    description: r#"Extracts the Y (latitude) coordinate of a `Point`, 2-element numeric tuple, or `Geometry` holding a `Point`."#,
    syntax: r#"st_y(point)"#,
    arguments: r#"- `point` — A `Point`, 2-element numeric tuple, or `Geometry` holding a `Point`."#,
    parameters: r#""#,
    returned_value: r#"Y coordinate as `Float64`."#,
    examples: r#"```sql
SELECT st_y((13.4, 52.5)::Point);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_CENTROID: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the geometric center (centroid) of a geometry."#,
    syntax: r#"st_centroid(g)"#,
    arguments: r#"- `g` — Any geometry value."#,
    parameters: r#""#,
    returned_value: r#"Centroid as `Point` (or `Nullable(Point)` returning `NULL` for empty geometries)."#,
    examples: r#"```sql
SELECT st_centroid([[(0, 0), (2, 0), (2, 2), (0, 2), (0, 0)]]::Polygon);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_ENVELOPE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the minimum axis-aligned bounding box of a geometry as a `Geometry` (`Polygon`, `LineString`, or `Point`)."#,
    syntax: r#"st_envelope(g)"#,
    arguments: r#"- `g` — Any geometry value."#,
    parameters: r#""#,
    returned_value: r#"Axis-aligned bounding geometry as `Geometry`."#,
    examples: r#"```sql
SELECT st_as_wkt(st_envelope([(0, 0), (2, 3)]::LineString));
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_CONVEX_HULL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the minimum convex geometry enclosing all vertices of `g` as a `Geometry`."#,
    syntax: r#"st_convex_hull(g)"#,
    arguments: r#"- `g` — Any geometry value."#,
    parameters: r#""#,
    returned_value: r#"Convex hull (`Point`, `LineString`, or `Polygon`) as `Geometry`."#,
    examples: r#"```sql
SELECT st_as_wkt(st_convex_hull([(0, 0), (2, 0), (1, 1), (2, 2), (0, 2)]::MultiPoint));
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_POLYGON_CONVEX_HULL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the convex hull of a geometry as a `Polygon` (empty `[]` for fewer than three non-collinear vertices)."#,
    syntax: r#"polygon_convex_hull(g)"#,
    arguments: r#"- `g` — A geometry or coordinate array."#,
    parameters: r#""#,
    returned_value: r#"Convex hull as `Polygon`."#,
    examples: r#"```sql
SELECT polygon_area(polygon_convex_hull([(0, 0), (2, 0), (1, 0.5), (2, 2), (0, 2)]));
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_INTERSECTION: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the geometric intersection shared by `g1` and `g2`."#,
    syntax: r#"st_intersection(g1, g2)"#,
    arguments: r#"- `g1, g2` — Two geometries."#,
    parameters: r#""#,
    returned_value: r#"Intersection as `Geometry`."#,
    examples: r#"```sql
SELECT st_area(st_intersection([[(0,0),(2,0),(2,2),(0,2),(0,0)]]::Polygon, [[(1,0),(3,0),(3,2),(1,2),(1,0)]]::Polygon));
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_POLYGONS_INTERSECTION: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the boolean intersection of two polygonal geometries as a `MultiPolygon`."#,
    syntax: r#"polygons_intersection(p1, p2)"#,
    arguments: r#"- `p1, p2` — Two `Ring`, `Polygon`, `MultiPolygon`, or polygonal `Geometry` values."#,
    parameters: r#""#,
    returned_value: r#"Boolean intersection as `MultiPolygon`."#,
    examples: r#"```sql
SELECT polygon_area(polygons_intersection([(0,0),(2,0),(2,2),(0,2)], [(1,0),(3,0),(3,2),(1,2)]));
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_UNION: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the geometric union of two compatible geometries."#,
    syntax: r#"st_union(g1, g2)"#,
    arguments: r#"- `g1, g2` — Two geometries of the same dimension."#,
    parameters: r#""#,
    returned_value: r#"Combined geometry as `Geometry`."#,
    examples: r#"```sql
SELECT st_area(st_union([[(0,0),(2,0),(2,2),(0,2),(0,0)]]::Polygon, [[(1,0),(3,0),(3,2),(1,2),(1,0)]]::Polygon));
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_POLYGONS_UNION: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the boolean union of two polygonal geometries as a `MultiPolygon`."#,
    syntax: r#"polygons_union(p1, p2)"#,
    arguments: r#"- `p1, p2` — Two `Ring`, `Polygon`, `MultiPolygon`, or polygonal `Geometry` values."#,
    parameters: r#""#,
    returned_value: r#"Boolean union as `MultiPolygon`."#,
    examples: r#"```sql
SELECT polygon_area(polygons_union([(0,0),(2,0),(2,2),(0,2)], [(1,0),(3,0),(3,2),(1,2)]));
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_DIFFERENCE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the geometric difference `g1 \ g2` (parts of `g1` not covered by `g2`)."#,
    syntax: r#"st_difference(g1, g2)"#,
    arguments: r#"- `g1, g2` — Two geometries."#,
    parameters: r#""#,
    returned_value: r#"Difference as `Geometry`."#,
    examples: r#"```sql
SELECT st_area(st_difference([[(0,0),(2,0),(2,2),(0,2),(0,0)]]::Polygon, [[(1,0),(3,0),(3,2),(1,2),(1,0)]]::Polygon));
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_SIMPLIFY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Simplifies a geometry using the Ramer-Douglas-Peucker algorithm with the given distance tolerance."#,
    syntax: r#"st_simplify(g, tolerance)"#,
    arguments: r#"- `g` — Any geometry value.
- `tolerance` — Non-negative numeric simplification epsilon."#,
    parameters: r#""#,
    returned_value: r#"Simplified geometry of the same domain type as `g`."#,
    examples: r#"```sql
SELECT st_num_points(st_simplify([(0, 0), (1, 0.05), (2, 0)]::LineString, 0.1));
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_NUM_POINTS: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the total number of coordinate vertices stored in a geometry."#,
    syntax: r#"st_num_points(g)"#,
    arguments: r#"- `g` — Any geometry value."#,
    parameters: r#""#,
    returned_value: r#"Vertex count as `UInt64`."#,
    examples: r#"```sql
SELECT st_num_points([(0, 0), (1, 1), (2, 0)]::LineString);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_GEOMETRY_TYPE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the concrete geometry type name (`Point`, `Ring`, `LineString`, `MultiPoint`, `MultiLineString`, `Polygon`, or `MultiPolygon`)."#,
    syntax: r#"st_geometry_type(g)"#,
    arguments: r#"- `g` — Any geometry value."#,
    parameters: r#""#,
    returned_value: r#"Type name as `String`."#,
    examples: r#"```sql
SELECT st_geometry_type(st_geom_from_wkt('POINT(1 2)'));
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_GEOM_FROM_WKT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Parses a Well-Known Text (WKT) string into a `Geometry` value."#,
    syntax: r#"st_geom_from_wkt(wkt_string)"#,
    arguments: r#"- `wkt_string` — UTF-8 WKT representation."#,
    parameters: r#""#,
    returned_value: r#"Parsed `Geometry`."#,
    examples: r#"```sql
SELECT st_geom_from_wkt('POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))');
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_AS_WKT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Serializes a geometry value to its Well-Known Text (WKT) string representation."#,
    syntax: r#"st_as_wkt(g)"#,
    arguments: r#"- `g` — Any geometry value."#,
    parameters: r#""#,
    returned_value: r#"WKT representation as `String`."#,
    examples: r#"```sql
SELECT st_as_wkt((1.5, 2.5)::Point);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_GEOM_FROM_GEOJSON: FunctionDocumentation = FunctionDocumentation {
    description: r#"Parses an RFC 7946 GeoJSON Geometry, Feature, or homogeneous FeatureCollection string into a `Geometry` value."#,
    syntax: r#"st_geom_from_geojson(geojson_string)"#,
    arguments: r#"- `geojson_string` — UTF-8 GeoJSON string."#,
    parameters: r#""#,
    returned_value: r#"Parsed `Geometry`."#,
    examples: r#"```sql
SELECT st_geom_from_geojson('{"type":"Point","coordinates":[13.4,52.5]}');
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ST_AS_GEOJSON: FunctionDocumentation = FunctionDocumentation {
    description: r#"Serializes a geometry value to an RFC 7946 GeoJSON Geometry string."#,
    syntax: r#"st_as_geojson(g)"#,
    arguments: r#"- `g` — Any geometry value."#,
    parameters: r#""#,
    returned_value: r#"GeoJSON string as `String`."#,
    examples: r#"```sql
SELECT st_as_geojson((13.4, 52.5)::Point);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_H3_LAT_LNG_TO_CELL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Indexes a WGS84 `(lat, lng)` coordinate into an H3 hexagonal cell at the specified resolution (`0..=15`)."#,
    syntax: r#"h3_lat_lng_to_cell(lat, lng, resolution)"#,
    arguments: r#"- `lat` — Latitude in degrees `[-90, 90]`.
- `lng` — Longitude in degrees `[-180, 180]`.
- `resolution` — Integer H3 resolution `0..=15`."#,
    parameters: r#""#,
    returned_value: r#"64-bit H3 cell index as `UInt64`."#,
    examples: r#"```sql
SELECT h3_lat_lng_to_cell(37.775938728915946, -122.41795063018799, 9);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_H3_CELL_TO_LAT_LNG: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the center `(lat, lng)` coordinates in degrees of an H3 cell index."#,
    syntax: r#"h3_cell_to_lat_lng(cell)"#,
    arguments: r#"- `cell` — Valid H3 cell index (`UInt64`)."#,
    parameters: r#""#,
    returned_value: r#"Center coordinates `(lat, lng)` as `Tuple(Float64, Float64)`."#,
    examples: r#"```sql
SELECT h3_cell_to_lat_lng(h3_lat_lng_to_cell(52.52, 13.405, 7));
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_H3_CELL_TO_PARENT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the parent (coarser) H3 cell index containing `cell` at `parent_resolution`."#,
    syntax: r#"h3_cell_to_parent(cell, parent_resolution)"#,
    arguments: r#"- `cell` — Valid H3 cell index.
- `parent_resolution` — Target resolution `<= h3_resolution(cell)`."#,
    parameters: r#""#,
    returned_value: r#"Parent H3 cell index as `UInt64`."#,
    examples: r#"```sql
SELECT h3_cell_to_parent(h3_lat_lng_to_cell(52.52, 13.405, 9), 5);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_H3_CELL_TO_CHILDREN: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns all descendant (finer) H3 cell indexes contained in `cell` at `child_resolution`."#,
    syntax: r#"h3_cell_to_children(cell, child_resolution)"#,
    arguments: r#"- `cell` — Valid H3 cell index.
- `child_resolution` — Target resolution `>= h3_resolution(cell)` (bounded to 1,000,000 output cells)."#,
    parameters: r#""#,
    returned_value: r#"Descendant H3 cell indexes as `Array(UInt64)`."#,
    examples: r#"```sql
SELECT length(h3_cell_to_children(h3_lat_lng_to_cell(52.52, 13.405, 5), 6));
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_H3_GRID_DISK: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns all H3 cells within grid distance `<= k` of `cell` (including `cell` itself)."#,
    syntax: r#"h3_grid_disk(cell, k)"#,
    arguments: r#"- `cell` — Valid H3 cell index.
- `k` — Non-negative grid ring radius (bounded to 1,000,000 output cells)."#,
    parameters: r#""#,
    returned_value: r#"Neighboring H3 cell indexes as `Array(UInt64)`."#,
    examples: r#"```sql
SELECT length(h3_grid_disk(h3_lat_lng_to_cell(52.52, 13.405, 7), 1));
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_H3_GRID_DISTANCE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the minimum grid distance (in hexagonal hops) between two H3 cells of the same resolution."#,
    syntax: r#"h3_grid_distance(origin, destination)"#,
    arguments: r#"- `origin` — Valid H3 cell index.
- `destination` — Valid H3 cell index at the same resolution as `origin`."#,
    parameters: r#""#,
    returned_value: r#"Non-negative hop distance as `Int64`."#,
    examples: r#"```sql
SELECT h3_grid_distance(c, c) FROM (SELECT h3_lat_lng_to_cell(52.52, 13.405, 7) AS c);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_H3_RESOLUTION: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the resolution (`0..=15`) of a valid H3 cell index."#,
    syntax: r#"h3_resolution(cell)"#,
    arguments: r#"- `cell` — Valid H3 cell index."#,
    parameters: r#""#,
    returned_value: r#"Resolution `0..=15` as `UInt8`."#,
    examples: r#"```sql
SELECT h3_resolution(h3_lat_lng_to_cell(52.52, 13.405, 9));
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_H3_IS_VALID: FunctionDocumentation = FunctionDocumentation {
    description: r#"Checks whether an integer represents a valid H3 cell index."#,
    syntax: r#"h3_is_valid(cell)"#,
    arguments: r#"- `cell` — Integer candidate H3 cell index."#,
    parameters: r#""#,
    returned_value: r#"`1` if valid, `0` otherwise (`UInt8`)."#,
    examples: r#"```sql
SELECT h3_is_valid(h3_lat_lng_to_cell(52.52, 13.405, 9)), h3_is_valid(0);
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Geospatial"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BM25: FunctionDocumentation = FunctionDocumentation {
    description: r#"Ranks String documents with BM25 over the table snapshot. Use as the single ORDER BY key with DESC and LIMIT over a column carrying a full_text index."#,
    syntax: r#"bm25(column, query)"#,
    arguments: r#"- `column` — Indexed String column.
- `query` — Statement-constant full-text query."#,
    parameters: r#""#,
    returned_value: r#"A nonnegative Float64 relevance score; larger scores rank first."#,
    examples: r#"```sql
SELECT id, content
FROM documents
ORDER BY bm25(content, 'columnar database') DESC
LIMIT 10;
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Search"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_RRF_SCORE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes one result's contribution to reciprocal-rank fusion: 1 / (rank_constant + rank). Sum contributions from independent ranked sources grouped by their shared row identity."#,
    syntax: r#"rrf_score(rank[, rank_constant])"#,
    arguments: r#"- `rank` — One-based positive rank in one source.
- `rank_constant` — Nonnegative fusion constant, 60 by default."#,
    parameters: r#""#,
    returned_value: r#"The source's Float64 contribution to the fused score."#,
    examples: r#"```sql
SELECT id, sum(rrf_score(rank, 60)) AS score
FROM ranked_sources
GROUP BY id
ORDER BY score DESC
LIMIT 10;
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Search"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ABS_F9AC6B05: FunctionDocumentation = FunctionDocumentation {
    description: r#"Calculates the absolute value of `x`. Has no effect if `x` is of an unsigned type. If `x` is of a signed type, it returns an unsigned number."#,
    syntax: r#"abs(x)"#,
    arguments: r#"- `x` — Value to get the absolute value of"#,
    parameters: r#""#,
    returned_value: r#"The absolute value of `x`"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT abs(-0.5)
```

```response title=Response
0.5
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arithmetic"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ACCURATECAST_2C2B52BD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a value to a specified data type. Unlike [`CAST`](#CAST), `checked_cast` performs stricter type checking and throws an exception if the conversion would result in a loss of data precision or if the conversion is not possible.

This function is safer than regular `CAST` as it prevents precision loss and invalid conversions.
"#,
    syntax: r#"checked_cast(x, T)"#,
    arguments: r#"- `x` — A value to convert. [`Any`](/reference/data-types)
- `T` — The target data type name. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the converted value with the target data type. [`Any`](/reference/data-types)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT checked_cast(42, 'UInt16')
```

```response title=Response
┌─checked_cast(42, 'UInt16')─┐
│                         42 │
└────────────────────────────┘
```

**String to number**

```sql title=Query
SELECT checked_cast('123.45', 'Float64')
```

```response title=Response
┌─checked_cast('123.45', 'Float64')─┐
│                            123.45 │
└───────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ACCURATECASTORDEFAULT_8863E9BD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a value to a specified data type.
Like [`checked_cast`](#checked_cast), but returns a default value instead of throwing an exception if the conversion cannot be performed accurately.

If a default value is provided as the second argument, it must be of the target type.
If no default value is provided, the default value of the target type is used.
"#,
    syntax: r#"checked_cast_or_default(x, T[, default_value])"#,
    arguments: r#"- `x` — A value to convert. [`Any`](/reference/data-types)
- `T` — The target data type name. [`const String`](/reference/data-types/string)
- `default_value` — Optional. Default value to return if conversion fails. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the converted value with the target data type, or the default value if conversion is not possible. [`Any`](/reference/data-types)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT checked_cast_or_default(42, 'String')
```

```response title=Response
┌─checked_cast_or_default(42, 'String')─┐
│ 42                                  │
└─────────────────────────────────────┘
```

**Failed conversion with explicit default**

```sql title=Query
SELECT checked_cast_or_default('abc', 'UInt32', 999::UInt32)
```

```response title=Response
┌─checked_cast_or_default('abc', 'UInt32', 999)─┐
│                                         999 │
└─────────────────────────────────────────────┘
```

**Failed conversion with implicit default**

```sql title=Query
SELECT checked_cast_or_default('abc', 'UInt32')
```

```response title=Response
┌─checked_cast_or_default('abc', 'UInt32')─┐
│                                      0 │
└────────────────────────────────────────┘
```
"#,
    introduced_in: r#"21.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ACCURATECASTORNULL_8362A601: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a value to a specified data type.
Like [`checked_cast`](#checked_cast), but returns `NULL` instead of throwing an exception if the conversion cannot be performed accurately.

This function combines the safety of [`checked_cast`](#checked_cast) with graceful error handling.
"#,
    syntax: r#"checked_cast_or_null(x, T)"#,
    arguments: r#"- `x` — A value to convert. [`Any`](/reference/data-types)
- `T` — The target data type name. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the converted value with the target data type, or `NULL` if conversion is not possible. [`Any`](/reference/data-types)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT checked_cast_or_null(42, 'String')
```

```response title=Response
┌─checked_cast_or_null(42, 'String')─┐
│ 42                               │
└──────────────────────────────────┘
```

**Failed conversion returns NULL**

```sql title=Query
SELECT checked_cast_or_null('abc', 'UInt32')
```

```response title=Response
┌─checked_cast_or_null('abc', 'UInt32')─┐
│                                ᴺᵁᴸᴸ │
└─────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ACOS_CBDB2632: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the arc cosine of the argument."#,
    syntax: r#"acos(x)"#,
    arguments: r#"- `x` — The value for which to find arc cosine of. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the arc cosine of x [`Float*`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT acos(0.5);
```

```response title=Response
1.0471975511965979
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ACOSH_23EE62EE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the inverse hyperbolic cosine."#,
    syntax: r#"acosh(x)"#,
    arguments: r#"- `x` — Hyperbolic cosine of angle. Values from the interval: `1 ≤ x < +∞`. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the angle, in radians. Values from the interval: `0 ≤ acosh(x) < +∞`. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT acosh(1)
```

```response title=Response
0
```
"#,
    introduced_in: r#"20.12.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ADDDAYS_4A4511E8: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Adds a specified number of days to a date, a date with time or a string-encoded date or date with time.
"#,
    syntax: r#"add_days(datetime, num)"#,
    arguments: r#"- `datetime` — Date or date with time to add specified number of days to. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`String`](/reference/data-types/string)
- `num` — Number of days to add. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `datetime` plus `num` days. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Add days to different date types**

```sql title=Query
WITH
    to_date('2024-01-01') AS date,
    to_datetime('2024-01-01 00:00:00') AS date_time,
    '2024-01-01 00:00:00' AS date_time_string
SELECT
    add_days(date, 5) AS add_days_with_date,
    add_days(date_time, 5) AS add_days_with_date_time,
    add_days(date_time_string, 5) AS add_days_with_date_time_string
```

```response title=Response
┌─add_days_with_date─┬─add_days_with_date_time─┬─add_days_with_date_time_string─┐
│         2024-01-06 │     2024-01-06 00:00:00 │        2024-01-06 00:00:00.000 │
└────────────────────┴─────────────────────────┴────────────────────────────────┘
```

**Using alternative INTERVAL syntax**

```sql title=Query
SELECT dateAdd('1998-06-16'::Date, INTERVAL 10 day)
```

```response title=Response
┌─plus(CAST('1⋯valDay(10))─┐
│               1998-06-26 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ADDMONTHS_1A8B1D19: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Adds a specified number of months to a date, a date with time or a string-encoded date or date with time.
"#,
    syntax: r#"add_months(datetime, num)"#,
    arguments: r#"- `datetime` — Date or date with time to add specified number of months to. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`String`](/reference/data-types/string)
- `num` — Number of months to add. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `datetime` plus `num` months [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Add months to different date types**

```sql title=Query
WITH
    to_date('2024-01-01') AS date,
    to_datetime('2024-01-01 00:00:00') AS date_time,
    '2024-01-01 00:00:00' AS date_time_string
SELECT
    add_months(date, 6) AS add_months_with_date,
    add_months(date_time, 6) AS add_months_with_date_time,
    add_months(date_time_string, 6) AS add_months_with_date_time_string
```

```response title=Response
┌─add_months_with_date─┬─add_months_with_date_time─┬─add_months_with_date_time_string─┐
│           2024-07-01 │       2024-07-01 00:00:00 │          2024-07-01 00:00:00.000 │
└──────────────────────┴───────────────────────────┴──────────────────────────────────┘
```

**Using alternative INTERVAL syntax**

```sql title=Query
SELECT dateAdd('1998-06-16'::Date, INTERVAL 10 month)
```

```response title=Response
┌─plus(CAST('1⋯lMonth(10))─┐
│               1999-04-16 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ADDQUARTERS_AF996380: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Adds a specified number of quarters to a date, a date with time or a string-encoded date or date with time.
"#,
    syntax: r#"add_quarters(datetime, num)"#,
    arguments: r#"- `datetime` — Date or date with time to add specified number of quarters to. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`String`](/reference/data-types/string)
- `num` — Number of quarters to add. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `datetime` plus `num` quarters [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Add quarters to different date types**

```sql title=Query
WITH
    to_date('2024-01-01') AS date,
    to_datetime('2024-01-01 00:00:00') AS date_time,
    '2024-01-01 00:00:00' AS date_time_string
SELECT
    add_quarters(date, 1) AS add_quarters_with_date,
    add_quarters(date_time, 1) AS add_quarters_with_date_time,
    add_quarters(date_time_string, 1) AS add_quarters_with_date_time_string
```

```response title=Response
┌─add_quarters_with_date─┬─add_quarters_with_date_time─┬─add_quarters_with_date_time_string─┐
│             2024-04-01 │         2024-04-01 00:00:00 │            2024-04-01 00:00:00.000 │
└────────────────────────┴─────────────────────────────┴────────────────────────────────────┘
```

**Using alternative INTERVAL syntax**

```sql title=Query
SELECT dateAdd('1998-06-16'::Date, INTERVAL 10 quarter)
```

```response title=Response
┌─plus(CAST('1⋯uarter(10))─┐
│               2000-12-16 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ADDWEEKS_0C3361F6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Adds a specified number of weeks to a date, a date with time or a string-encoded date or date with time.
"#,
    syntax: r#"add_weeks(datetime, num)"#,
    arguments: r#"- `datetime` — Date or date with time to add specified number of weeks to. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`String`](/reference/data-types/string)
- `num` — Number of weeks to add. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `datetime` plus `num` weeks [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Add weeks to different date types**

```sql title=Query
WITH
    to_date('2024-01-01') AS date,
    to_datetime('2024-01-01 00:00:00') AS date_time,
    '2024-01-01 00:00:00' AS date_time_string
SELECT
    add_weeks(date, 5) AS add_weeks_with_date,
    add_weeks(date_time, 5) AS add_weeks_with_date_time,
    add_weeks(date_time_string, 5) AS add_weeks_with_date_time_string
```

```response title=Response
┌─add_weeks_with_date─┬─add_weeks_with_date_time─┬─add_weeks_with_date_time_string─┐
│          2024-02-05 │      2024-02-05 00:00:00 │         2024-02-05 00:00:00.000 │
└─────────────────────┴──────────────────────────┴─────────────────────────────────┘
```

**Using alternative INTERVAL syntax**

```sql title=Query
SELECT dateAdd('1998-06-16'::Date, INTERVAL 10 week)
```

```response title=Response
┌─plus(CAST('1⋯alWeek(10))─┐
│               1998-08-25 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ADDYEARS_55A9767A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Adds a specified number of years to a date, a date with time or a string-encoded date or date with time.
"#,
    syntax: r#"add_years(datetime, num)"#,
    arguments: r#"- `datetime` — Date or date with time to add specified number of years to. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`String`](/reference/data-types/string)
- `num` — Number of years to add. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `datetime` plus `num` years [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Add years to different date types**

```sql title=Query
WITH
    to_date('2024-01-01') AS date,
    to_datetime('2024-01-01 00:00:00') AS date_time,
    '2024-01-01 00:00:00' AS date_time_string
SELECT
    add_years(date, 1) AS add_years_with_date,
    add_years(date_time, 1) AS add_years_with_date_time,
    add_years(date_time_string, 1) AS add_years_with_date_time_string
```

```response title=Response
┌─add_years_with_date─┬─add_years_with_date_time─┬─add_years_with_date_time_string─┐
│          2025-01-01 │      2025-01-01 00:00:00 │         2025-01-01 00:00:00.000 │
└─────────────────────┴──────────────────────────┴─────────────────────────────────┘
```

**Using alternative INTERVAL syntax**

```sql title=Query
SELECT dateAdd('1998-06-16'::Date, INTERVAL 10 year)
```

```response title=Response
┌─plus(CAST('1⋯alYear(10))─┐
│               2008-06-16 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_AGE_7D637D27: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the unit component of the difference between `startdate` and `enddate`.
The difference is calculated using a precision of 1 nanosecond.

For example, the difference between 2021-12-29 and 2022-01-01 is 3 days for the day unit,
0 months for the month unit, and 0 years for the year unit.

For an alternative to age, see function [`date_diff`](#date_diff).
"#,
    syntax: r#"age('unit', startdate, enddate[, timezone])"#,
    arguments: r#"- `unit` — The type of interval for result.

| Unit        | Possible values                          |
|-------------|------------------------------------------|
| nanosecond  | `nanosecond`, `nanoseconds`, `ns`        |
| microsecond | `microsecond`, `microseconds`, `us`, `u` |
| millisecond | `millisecond`, `milliseconds`, `ms`      |
| second      | `second`, `seconds`, `ss`, `s`           |
| minute      | `minute`, `minutes`, `mi`, `n`           |
| hour        | `hour`, `hours`, `hh`, `h`               |
| day         | `day`, `days`, `dd`, `d`                 |
| week        | `week`, `weeks`, `wk`, `ww`              |
| month       | `month`, `months`, `mm`, `m`             |
| quarter     | `quarter`, `quarters`, `qq`, `q`         |
| year        | `year`, `years`, `yyyy`, `yy`            |
 - `startdate` — The first time value to subtract (the subtrahend). [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `enddate` — The second time value to subtract from (the minuend). [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `timezone` — Optional. Timezone name. If specified, it is applied to both startdate and enddate. If not specified, timezones of startdate and enddate are used. If they are not the same, the result is unspecified. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the difference between enddate and startdate expressed in unit. [`Int32`](/reference/data-types/int-uint)"#,
    examples: r#"**Calculate age in hours**

```sql title=Query
SELECT age('hour', to_datetime('2018-01-01 22:30:00'), to_datetime('2018-01-02 23:00:00'))
```

```response title=Response
┌─age('hour', to_datetime('2018-01-01 22:30:00'), to_datetime('2018-01-02 23:00:00'))─┐
│                                                                                24 │
└───────────────────────────────────────────────────────────────────────────────────┘
```

**Calculate age in different units**

```sql title=Query
SELECT
    to_date('2022-01-01') AS e,
    to_date('2021-12-29') AS s,
    age('day', s, e) AS day_age,
    age('month', s, e) AS month_age,
    age('year', s, e) AS year_age
```

```response title=Response
┌──────────e─┬──────────s─┬─day_age─┬─month_age─┬─year_age─┐
│ 2022-01-01 │ 2021-12-29 │       3 │         0 │        0 │
└────────────┴────────────┴─────────┴───────────┴──────────┘
```
"#,
    introduced_in: r#"23.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ANY_100B8CAD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Selects the first encountered value of a column.

:::warning
As a query can be executed in arbitrary order, the result of this function is non-deterministic. If you need an arbitrary but deterministic result, use functions min or max.
:::

By default, the function never returns NULL, i.e. ignores NULL values in the input column.
However, if the function is used with the `RESPECT NULLS` modifier, it returns the first value reads no matter if NULL or not.

**Implementation details**

In some cases, you can rely on the order of execution.
This applies to cases when `SELECT` comes from a subquery that uses `ORDER BY`.

When a `SELECT` query has the `GROUP BY` clause or at least one aggregate function, the query engine requires that all expressions in the `SELECT`, `HAVING`, and `ORDER BY` clauses be calculated from keys or from aggregate functions.
In other words, each column selected from the table must be used either in keys or inside aggregate functions.
To get behavior like in MySQL, you can put the other columns in the `any` aggregate function.

:::note
The return type of the function is the same as the input, except for LowCardinality which is discarded.
This means that given no rows as input it will return the default value of that type (0 for integers, or Null for a Nullable() column).
You might use the -OrNull combinator to modify this behaviour.
:::
"#,
    syntax: r#"any(column)[ RESPECT NULLS]"#,
    arguments: r#"- `column` — The column name. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the first value encountered.
     [`Any`](/reference/data-types)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE tab (city Nullable(String)) ENGINE=MemoryStore;
INSERT INTO tab (city) VALUES (NULL), ('Amsterdam'), ('New York'), ('Tokyo'), ('Valencia'), (NULL);
SELECT any(city), anyRespectNulls(city) FROM tab;
```

```response title=Response
┌─any(city)─┬─anyRespectNulls(city)─┐
│ Amsterdam │ ᴺᵁᴸᴸ                  │
└───────────┴───────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_ANYHEAVY_0E658401: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Selects a frequently occurring value using the [heavy hitters](https://doi.org/10.1145/762471.762473) algorithm.
If there is a value that occurs more than in half the cases in each of the query's execution threads, this value is returned.
Normally, the result is nondeterministic.
"#,
    syntax: r#"anyHeavy(column)"#,
    arguments: r#"- `column` — The column name. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a frequently occurring value. The result is nondeterministic. [`Any`](/reference/data-types)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT anyHeavy(AirlineID) AS res
FROM ontime;
```

```response title=Response
┌───res─┐
│ 19690 │
└───────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_ANYLAST_CDBBE273: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Selects the last encountered value of a column.

:::warning
As a query can be executed in arbitrary order, the result of this function is non-deterministic.
If you need an arbitrary but deterministic result, use functions [min](/reference/functions/aggregate-functions/min) or [max](/reference/functions/aggregate-functions/max).
:::

By default, the function never returns NULL, i.e. ignores NULL values in the input column.
However, if the function is used with the `RESPECT NULLS` modifier, it returns the last value reads no matter if NULL or not.
"#,
    syntax: r#"anyLast(column) [RESPECT NULLS]"#,
    arguments: r#"- `column` — The column name. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the last value encountered. [`Any`](/reference/data-types)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE tab(city Nullable(String)) ENGINE=MemoryStore;
INSERT INTO tab (city) VALUES ('Amsterdam'), (NULL), ('New York'), ('Tokyo'), ('Valencia'), (NULL);
SELECT anyLast(city), anyLastRespectNulls(city) FROM tab;
```

```response title=Response
┌─anyLast(city)─┬─anyLastRespectNulls(city)─┐
│ Valencia      │ ᴺᵁᴸᴸ                      │
└───────────────┴───────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_ARGMAX_74BC1B36: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the `arg` value for a maximum `val` value. If there are multiple rows with equal `val` being the maximum, which of the associated `arg` is returned is not deterministic.
Both parts the `arg` and the `max` behave as [aggregate functions](/reference/functions/aggregate-functions), they both [skip `Null`](/reference/functions/aggregate-functions#null-processing) during processing and return not `Null` values if not `Null` values are available.

**See also**

- [Tuple](/reference/data-types/tuple)
"#,
    syntax: r#"argMax(arg, val)"#,
    arguments: r#"- `arg` — Argument for which to find the maximum value. [`const String`](/reference/data-types/string)
- `val` — The maximum value. [`(U)Int8/16/32/64`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`Tuple`](/reference/data-types/tuple)"#,
    parameters: r#""#,
    returned_value: r#"Returns the `arg` value that corresponds to maximum `val` value. Type matches `arg` type."#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT argMax(user, salary) FROM salary;
```

```response title=Response
┌─argMax(user, salary)─┐
│ director             │
└──────────────────────┘
```

**Extended example with NULL handling**

```sql title=Query
CREATE TABLE test
(
    a Nullable(String),
    b Nullable(Int64)
)
ENGINE = MemoryStore AS
SELECT *
FROM VALUES(('a', 1), ('b', 2), ('c', 2), (NULL, 3), (NULL, NULL), ('d', NULL));

SELECT argMax(a, b), max(b) FROM test;
```

```response title=Response
┌─argMax(a, b)─┬─max(b)─┐
│ b            │      3 │
└──────────────┴────────┘
```

**Using Tuple in arguments**

```sql title=Query
SELECT argMax(a, (b,a)) FROM test;
```

```response title=Response
┌─argMax(a, tuple(b, a))─┐
│ c                      │
└────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_ARGMIN_4494E147: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the `arg` value for a minimum `val` value. If there are multiple rows with equal `val` being the maximum, which of the associated `arg` is returned is not deterministic.
Both parts the `arg` and the `min` behave as [aggregate functions](/reference/functions/aggregate-functions), they both [skip `Null`](/reference/functions/aggregate-functions#null-processing) during processing and return not `Null` values if not `Null` values are available.

**See also**

- [Tuple](/reference/data-types/tuple)
"#,
    syntax: r#"argMin(arg, val)"#,
    arguments: r#"- `arg` — Argument for which to find the maximum value. [`const String`](/reference/data-types/string)
- `val` — The minimum value. [`(U)Int8/16/32/64`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`Tuple`](/reference/data-types/tuple)"#,
    parameters: r#""#,
    returned_value: r#"Returns the `arg` value that corresponds to minimum `val` value. Type matches `arg` type."#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT argMin(user, salary) FROM salary;
```

```response title=Response
┌─argMin(user, salary)─┐
│ worker               │
└──────────────────────┘
```

**Extended example with NULL handling**

```sql title=Query
CREATE TABLE test
(
    a Nullable(String),
    b Nullable(Int64)
)
ENGINE = MemoryStore AS
SELECT *
FROM VALUES((NULL, 0), ('a', 1), ('b', 2), ('c', 2), (NULL, NULL), ('d', NULL));

SELECT argMin(a, b), min(b) FROM test;
```

```response title=Response
┌─argMin(a, b)─┬─min(b)─┐
│ a            │      0 │
└──────────────┴────────┘
```

**Using Tuple in arguments**

```sql title=Query
SELECT argMin(a, (b, a)), min(tuple(b, a)) FROM test;
```

```response title=Response
┌─argMin(a, tuple(b, a))─┬─min(tuple(b, a))─┐
│ d                      │ (NULL,NULL)      │
└────────────────────────┴──────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_ARRAY_F1F713C9: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Creates an array from the function arguments.

The arguments should be constants and have types that share a common supertype.
At least one argument must be passed, because otherwise it isn't clear which type of array to create.
This means that you can't use this function to create an empty array. To do so, use the `emptyArray*` function.

Use the `[ ]` operator for the same functionality.
"#,
    syntax: r#"array(x1 [, x2, ..., xN])"#,
    arguments: r#"- `x1` — Constant value of any type T. If only this argument is provided, the array will be of type T. - `[, x2, ..., xN]` — Additional N constant values sharing a common supertype with `x1`"#,
    parameters: r#""#,
    returned_value: r#"Returns an array, where 'T' is the smallest common type out of the passed arguments. [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Valid usage**

```sql title=Query
SELECT array(to_int32(1), to_uint16(2), to_int8(3)) AS a, toTypeName(a)
```

```response title=Response
┌─a───────┬─toTypeName(a)─┐
│ [1,2,3] │ Array(Int32)  │
└─────────┴───────────────┘
```

**Invalid usage**

```sql title=Query
SELECT array(to_int32(5), to_datetime('1998-06-16'), to_int8(5)) AS a, toTypeName(a)
```

```response title=Response
Received exception from server (version 25.4.3):
Code: 386. DB::Exception: Received from localhost:9000. DB::Exception:
There is no supertype for types Int32, DateTime, Int8 ...
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYALL_CBEADCB4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns `1` if lambda `func(x [, y1, y2, ... yN])` returns true for all elements. Otherwise, it returns `0`."#,
    syntax: r#"array_all(func(x[, y1, ..., yN]), source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array)
- `cond1_arr, ...` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if the lambda function returns true for all elements, `0` otherwise [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**All elements match**

```sql title=Query
SELECT array_all(x, y -> x=y, [1, 2, 3], [1, 2, 3])
```

```response title=Response
1
```

**Not all elements match**

```sql title=Query
SELECT array_all(x, y -> x=y, [1, 2, 3], [1, 1, 1])
```

```response title=Response
0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYAVG_5A841F96: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the average of elements in the source array.

If a lambda function `func` is specified, returns the average of elements of the lambda results.
"#,
    syntax: r#"array_avg([func(x[, y1, ..., yN])], source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — Optional. A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array)
- `[, cond1_arr, ... , condN_arr]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns the average of elements in the source array, or the average of elements of the lambda results if provided. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Basic example**

```sql title=Query
SELECT array_avg([1, 2, 3, 4]);
```

```response title=Response
2.5
```

**Usage with lambda function**

```sql title=Query
SELECT array_avg(x, y -> x*y, [2, 3], [2, 3]) AS res;
```

```response title=Response
6.5
```
"#,
    introduced_in: r#"21.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYCONCAT_E18887C7: FunctionDocumentation = FunctionDocumentation {
    description: r#"Combines arrays passed as arguments."#,
    syntax: r#"array_concat(arr1 [, arr2, ... , arrN])"#,
    arguments: r#"- `arr1 [, arr2, ... , arrN]` — N number of arrays to concatenate. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns a single combined array from the provided array arguments. [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_concat([1, 2], [3, 4], [5, 6]) AS res
```

```response title=Response
[1, 2, 3, 4, 5, 6]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYCOUNT_2AE5FAD3: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the number of elements for which `func(arr1[i], ..., arrN[i])` returns true.
If `func` is not specified, it returns the number of non-zero elements in the array.

`array_count` is a [higher-order function](/reference/functions/regular-functions/overview#higher-order-functions).
"#,
    syntax: r#"array_count([func, ] arr1, ...)"#,
    arguments: r#"- `func` — Optional. Function to apply to each element of the array(s). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `arr1, ..., arrN` — N arrays. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns the number of elements for which `func` returns true. Otherwise, returns the number of non-zero elements in the array. [`UInt32`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_count(x -> (x % 2), groupArray(number)) FROM numbers(10)
```

```response title=Response
5
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYCUMSUM_FE430972: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns an array of the partial (running) sums of the elements in the source array. If a lambda function is specified, the sum is computed from applying the lambda to the array elements at each position."#,
    syntax: r#"array_cumulative_sum([func,] arr1[, arr2, ... , arrN])"#,
    arguments: r#"- `func` — Optional. A lambda function to apply to the array elements at each position. [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `arr1` — The source array of numeric values. [`Array(T)`](/reference/data-types/array)
- `[arr2, ..., arrN]` — Optional. Additional arrays of the same size, passed as arguments to the lambda function if specified. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array of the partial sums of the elements in the source array. The result type matches the input array's numeric type. [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT array_cumulative_sum([1, 1, 1, 1]) AS res
```

```response title=Response
[1, 2, 3, 4]
```

**With lambda**

```sql title=Query
SELECT array_cumulative_sum(x -> x * 2, [1, 2, 3]) AS res
```

```response title=Response
[2, 6, 12]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYDIFFERENCE_E2153005: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates an array of differences between adjacent array elements.
The first element of the result array will be 0, the second `arr[1] - arr[0]`, the third `arr[2] - arr[1]`, etc.
The type of elements in the result array are determined by the type inference rules for subtraction (e.g. `UInt8` - `UInt8` = `Int16`).
"#,
    syntax: r#"array_adjacent_differences(arr)"#,
    arguments: r#"- `arr` — Array for which to calculate differences between adjacent elements. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array of differences between adjacent array elements [`UInt*`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_adjacent_differences([1, 2, 3, 4]);
```

```response title=Response
[0,1,1,1]
```

**Example of overflow due to result type Int64**

```sql title=Query
SELECT array_adjacent_differences([0, 10000000000000000000]);
```

```response title=Response
┌─array_adjacent_differences([0, 10000000000000000000])─┐
│ [0,-8446744073709551616]                   │
└────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYDISTINCT_CF00E60F: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns an array containing only the distinct elements of an array."#,
    syntax: r#"array_distinct(arr)"#,
    arguments: r#"- `arr` — Array for which to extract distinct elements. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array containing the distinct elements [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_distinct([1, 2, 2, 3, 1]);
```

```response title=Response
[1,2,3]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYELEMENT_012AE1BF: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Gets the element of the provided array with index `n` where `n` can be any integer type.
If the index falls outside of the bounds of an array, it returns a default value (0 for numbers, an empty string for strings, etc.),
except for arguments of a non-constant array and a constant index 0. In this case there will be an error `Array indices are 1-based`.

When `n` is an array of integers, returns an array of the elements at the specified positions (a gather operation).
This is equivalent to `array_map(i -> arr[i], n)`, but has a separate, more efficient implementation.
Out-of-bounds positions produce the default value, the same as for a scalar index.
The index elements may be nullable. A `NULL` index produces `NULL` (and makes the result element type nullable) when the element type can be
wrapped in `Nullable`; for element types that cannot be inside `Nullable` (such as `Array`, `Map`), a `NULL` index produces the
default value instead. This is the same behavior as for a scalar `NULL` index.

:::note
Arrays are one-indexed.
:::

Negative indexes are supported. In this case, the corresponding element is selected, numbered from the end. For example, `arr[-1]` is the last item in the array.

Operator `[n]` provides the same functionality.

The first argument may also be a [QBit](/sql-reference/data-types/qbit): the n-th vector element is reconstructed at the full precision of the QBit element type, reading only the bit planes of the stride group that contains it.
"#,
    syntax: r#"array_element(arr, n)"#,
    arguments: r#"- `arr` — The array to search. [`Array(T)`](/reference/data-types/array) or [`QBit`](/reference/data-types/qbit). - `n` — Position of the element to get, or an array of positions. The positions may be nullable. [`(U)Int*`](/reference/data-types/int-uint) or [`Array((U)Int*)`](/reference/data-types/array)."#,
    parameters: r#""#,
    returned_value: r#"When `n` is a scalar, returns the element of type `T`. When `n` is an array, returns `Array(Nullable(T))` if the index elements are nullable and `T` can be wrapped in `Nullable`, otherwise `Array(T)`. [`Any`](/reference/data-types) or [`Array(T)`](/reference/data-types/array) or [`Array(Nullable(T))`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_element(arr, 2) FROM (SELECT [1, 2, 3] AS arr)
```

```response title=Response
2
```

**Negative indexing**

```sql title=Query
SELECT array_element(arr, -1) FROM (SELECT [1, 2, 3] AS arr)
```

```response title=Response
3
```

**Using [n] notation**

```sql title=Query
SELECT arr[2] FROM (SELECT [1, 2, 3] AS arr)
```

```response title=Response
2
```

**Index out of array bounds**

```sql title=Query
SELECT array_element(arr, 4) FROM (SELECT [1, 2, 3] AS arr)
```

```response title=Response
0
```

**Array of indices**

```sql title=Query
SELECT [10, 20, 30, 40][[2, 4, 1]]
```

```response title=Response
[20,40,10]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYENUMERATE_40EFFCAA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the array `[1, 2, 3, ..., length (arr)]`

This function is normally used with the [`ARRAY JOIN`](/reference/statements/select/array-join) clause. It allows counting something just
once for each array after applying `ARRAY JOIN`.
This function can also be used in higher-order functions. For example, you can use it to get array indexes for elements that match a condition."#,
    syntax: r#"array_indices(arr)"#,
    arguments: r#"- `arr` — The array to enumerate. [`Array`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns the array `[1, 2, 3, ..., length (arr)]`. [`Array(UInt32)`](/reference/data-types/array)"#,
    examples: r#"```sql
SELECT array_indices(['release-stable', 'dev', 'security']);
```

```text
[1,2,3]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYEXCEPT_6610170C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an array containing elements from `source` that are not present in `except`, preserving the original order.

This function performs a set difference operation between two arrays. For each element in `source`, it checks if the element exists in `except` (using exact comparison). If not, the element is included in the result.

The operation maintains these properties:
1. Order of elements from `source` is preserved
2. Duplicates in `source` are preserved if they don't exist in `except`
3. NULL is handled as a separate value
"#,
    syntax: r#"array_except(source, except)"#,
    arguments: r#"- `source` — The source array containing elements to filter.  [`Array(T)`](/reference/data-types/array)
- `except` — The array containing elements to exclude from the result.  [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array of the same type as the input array containing elements from `source` that weren't found in `except`.  [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**basic**

```sql title=Query
SELECT array_except([1, 2, 3, 2, 4], [3, 5])
```

```response title=Response
[1, 2, 2, 4]
```

**with_nulls1**

```sql title=Query
SELECT array_except([1, NULL, 2, NULL], [2])
```

```response title=Response
[1, NULL, NULL]
```

**with_nulls2**

```sql title=Query
SELECT array_except([1, NULL, 2, NULL], [NULL, 2, NULL])
```

```response title=Response
[1]
```

**strings**

```sql title=Query
SELECT array_except(['apple', 'banana', 'cherry'], ['banana', 'date'])
```

```response title=Response
['apple', 'cherry']
```
"#,
    introduced_in: r#"25.9.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYEXISTS_4B16220C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns `1` if there is at least one element in a source array for which `func(x[, y1, y2, ... yN])` returns true. Otherwise, it returns `0`."#,
    syntax: r#"array_any(func(x[, y1, ..., yN]), source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array)
- `[, cond1_arr, ... , condN_arr]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if the lambda function returns true for at least one element, `0` otherwise [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_any(x, y -> x=y, [1, 2, 3], [0, 0, 0])
```

```response title=Response
0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYFILTER_2097B464: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns an array containing only the elements in the source array for which a lambda function returns true."#,
    syntax: r#"array_filter(func(x[, y1, ..., yN]), source_arr[, cond1_arr, ... , condN_arr])]"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array)
- `[, cond1_arr, ... , condN_arr]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns a subset of the source array [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Example 1**

```sql title=Query
SELECT array_filter(x -> x LIKE '%World%', ['Hello', 'abc World']) AS res
```

```response title=Response
['abc World']
```

**Example 2**

```sql title=Query
SELECT
    array_filter(
        (i, x) -> x LIKE '%World%',
        array_indices(arr),
        ['Hello', 'abc World'] AS arr)
    AS res
```

```response title=Response
[2]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYFIRST_63F72291: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the first element in the source array for which `func(x[, y1, y2, ... yN])` returns true, otherwise it returns a default value.
"#,
    syntax: r#"array_first(func(x[, y1, ..., yN]), source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [Lambda function](/reference/functions/regular-functions/overview#arrow-operator-and-lambda). - `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array). - `[, cond1_arr, ... , condN_arr]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)."#,
    parameters: r#""#,
    returned_value: r#"Returns the first element of the source array for which `λ` is true, otherwise returns the default value of `T`."#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_first(x, y -> x=y, ['a', 'b', 'c'], ['c', 'b', 'a'])
```

```response title=Response
b
```

**No match**

```sql title=Query
SELECT array_first(x, y -> x=y, [0, 1, 2], [3, 3, 3]) AS res, toTypeName(res)
```

```response title=Response
0 UInt8
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYFIRSTINDEX_DD7F0ED6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the index of the first element in the source array for which `func(x[, y1, y2, ... yN])` returns true, otherwise it returns '0'."#,
    syntax: r#"array_first_index(func(x[, y1, ..., yN]), source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [Lambda function](/reference/functions/regular-functions/overview#arrow-operator-and-lambda). - `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array). - `[, cond1_arr, ... , condN_arr]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)."#,
    parameters: r#""#,
    returned_value: r#"Returns the index of the first element of the source array for which `func` is true, otherwise returns `0` [`UInt32`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_first_index(x, y -> x=y, ['a', 'b', 'c'], ['c', 'b', 'a'])
```

```response title=Response
2
```

**No match**

```sql title=Query
SELECT array_first_index(x, y -> x=y, ['a', 'b', 'c'], ['d', 'e', 'f'])
```

```response title=Response
0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYFIRSTORNULL_9165A5B6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the first element in the source array for which `func(x[, y1, y2, ... yN])` returns true, otherwise it returns `NULL`.
"#,
    syntax: r#"array_first_or_null(func(x[, y1, ..., yN]), source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array)
- `[, cond1_arr, ... , condN_arr]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns the first element of the source array for which `func` is true, otherwise returns `NULL`."#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_first_or_null(x, y -> x=y, ['a', 'b', 'c'], ['c', 'b', 'a'])
```

```response title=Response
b
```

**No match**

```sql title=Query
SELECT array_first_or_null(x, y -> x=y, [0, 1, 2], [3, 3, 3]) AS res, toTypeName(res)
```

```response title=Response
NULL Nullable(UInt8)
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYFOLD_6D88A1F3: FunctionDocumentation = FunctionDocumentation {
    description: r#"Applies a lambda function to one or more equally-sized arrays and collects the result in an accumulator."#,
    syntax: r#"array_fold(λ(acc, x1 [, x2, x3, ... xN]), arr1 [, arr2, arr3, ... arrN], acc)"#,
    arguments: r#"- `λ(x, x1 [, x2, x3, ... xN])` — A lambda function `λ(acc, x1 [, x2, x3, ... xN]) → F(acc, x1 [, x2, x3, ... xN])` where `F` is an operation applied to `acc` and array values from `x` with the result of `acc` re-used. [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `arr1 [, arr2, arr3, ... arrN]` — N arrays over which to operate. [`Array(T)`](/reference/data-types/array)
- `acc` — Accumulator value with the same type as the return type of the Lambda function."#,
    parameters: r#""#,
    returned_value: r#"Returns the final `acc` value."#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_fold(acc,x -> acc + x*2, [1, 2, 3, 4], 3::Int64) AS res;
```

```response title=Response
23
```

**Fibonacci sequence**

```sql title=Query
SELECT array_fold(acc, x -> (acc.2, acc.2 + acc.1),range(number),(1::Int64, 0::Int64)).1 AS fibonacci FROM numbers(1,10);
```

```response title=Response
┌─fibonacci─┐
│         0 │
│         1 │
│         1 │
│         2 │
│         3 │
│         5 │
│         8 │
│        13 │
│        21 │
│        34 │
└───────────┘
```

**Example using multiple arrays**

```sql title=Query
SELECT array_fold(
(acc, x, y) -> acc + (x * y),
[1, 2, 3, 4],
[10, 20, 30, 40],
0::Int64
) AS res;
```

```response title=Response
300
```
"#,
    introduced_in: r#"23.10.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYINTERSECT_6E91C79B: FunctionDocumentation = FunctionDocumentation {
    description: r#"Takes multiple arrays and returns an array with elements which are present in all source arrays. The result contains only unique values."#,
    syntax: r#"array_intersect(arr, arr1, ..., arrN)"#,
    arguments: r#"- `arrN` — N arrays from which to make the new array. [`Array(T)`](/reference/data-types/array)."#,
    parameters: r#""#,
    returned_value: r#"Returns an array with distinct elements that are present in all N arrays [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
array_intersect([1, 2], [1, 3], [2, 3]) AS empty_intersection,
array_intersect([1, 2], [1, 3], [1, 4]) AS non_empty_intersection
```

```response title=Response
┌─empty_intersection─┬─non_empty_intersection─┐
│ []                 │ [1]                    │
└────────────────────┴────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYJOIN_774947AD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
The `array_expand_rows` function takes a row that contains an array and unfolds it, generating multiple rows – one for each element in the array.
This is in contrast to scalar functions which map input values to output values within the same row,
and Aggregate Functions which take a group of rows and "compress" or "reduce" them into a single summary row
(or a single value within a summary row if used with `GROUP BY`).

All the values in the columns are simply copied, except the values in the column where this function is applied;
these are replaced with the corresponding array value.

`array_expand_rows` cannot be used in a `JOIN ON` condition that is evaluated during the join, because such a condition must
preserve the number of rows. A condition that applies to one side only, and an equality key over `array_expand_rows`, are
extracted before the join and are unaffected. A non-disjunctive `ALL INNER JOIN` condition is also unaffected,
because there the condition is applied after the join instead.
Where the expansion depends on one side only, move it into an `ARRAY JOIN` in a subquery before the join; a condition whose `array_expand_rows` argument reads columns from both sides has to be restructured."#,
    syntax: r#"array_expand_rows(arr)"#,
    arguments: r#"- `arr` — An array to unfold. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns a set of rows unfolded from `arr`."#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT array_expand_rows([1, 2, 3] AS src) AS dst, 'Hello', src
```

```response title=Response
┌─dst─┬─\'Hello\'─┬─src─────┐
│   1 │ Hello     │ [1,2,3] │
│   2 │ Hello     │ [1,2,3] │
│   3 │ Hello     │ [1,2,3] │
└─────┴───────────┴─────────┘
```

**array_expand_rows affects all sections of the query**

```sql title=Query
-- The array_expand_rows function affects all sections of the query, including the WHERE section. Notice the result 2, even though the subquery returned 1 row.

SELECT sum(1) AS impressions
FROM
(
    SELECT ['Istanbul', 'Berlin', 'Bobruisk'] AS cities
)
WHERE array_expand_rows(cities) IN ['Istanbul', 'Berlin'];
```

```response title=Response
┌─impressions─┐
│           2 │
└─────────────┘
```

**Using multiple array_expand_rows functions**

```sql title=Query
-- A query can use multiple array_expand_rows functions. In this case, the transformation is performed multiple times and the rows are multiplied.

SELECT
    sum(1) AS impressions,
    array_expand_rows(cities) AS city,
    array_expand_rows(browsers) AS browser
FROM
(
    SELECT
        ['Istanbul', 'Berlin', 'Bobruisk'] AS cities,
        ['Firefox', 'Chrome', 'Chrome'] AS browsers
)
GROUP BY
    2,
    3
ORDER BY
    city,
    browser
```

```response title=Response
┌─impressions─┬─city─────┬─browser─┐
│           2 │ Berlin   │ Chrome  │
│           1 │ Berlin   │ Firefox │
│           2 │ Bobruisk │ Chrome  │
│           1 │ Bobruisk │ Firefox │
│           2 │ Istanbul │ Chrome  │
│           1 │ Istanbul │ Firefox │
└─────────────┴──────────┴─────────┘
```

**Unexpected results due to optimizations**

```sql title=Query
-- Using multiple array_expand_rows with the same expression may not produce the expected result due to optimizations.
-- For these cases, consider modifying the repeated array expression with extra operations that do not affect join result.
-- e.g. array_expand_rows(array_sort(arr)), array_expand_rows(array_concat(arr, []))

SELECT
    array_expand_rows(dice) as first_throw,
    /* array_expand_rows(dice) as second_throw */ -- is technically correct, but will annihilate result set
    array_expand_rows(array_concat(dice, [])) as second_throw -- intentionally changed expression to force re-evaluation
FROM (
    SELECT [1, 2, 3, 4, 5, 6] as dice
);
```

```response title=Response
┌─first_throw─┬─second_throw─┐
│           1 │            1 │
│           1 │            2 │
│           1 │            3 │
│           1 │            4 │
│           1 │            5 │
│           1 │            6 │
│           2 │            1 │
│           2 │            2 │
│           2 │            3 │
│           2 │            4 │
│           2 │            5 │
│           2 │            6 │
│           3 │            1 │
│           3 │            2 │
│           3 │            3 │
│           3 │            4 │
│           3 │            5 │
│           3 │            6 │
│           4 │            1 │
│           4 │            2 │
│           4 │            3 │
│           4 │            4 │
│           4 │            5 │
│           4 │            6 │
│           5 │            1 │
│           5 │            2 │
│           5 │            3 │
│           5 │            4 │
│           5 │            5 │
│           5 │            6 │
│           6 │            1 │
│           6 │            2 │
│           6 │            3 │
│           6 │            4 │
│           6 │            5 │
│           6 │            6 │
└─────────────┴──────────────┘
```

**Using the ARRAY JOIN syntax**

```sql title=Query
-- Note the ARRAY JOIN syntax in the `SELECT` query below, which provides broader possibilities.
-- ARRAY JOIN allows you to convert multiple arrays with the same number of elements at a time.

SELECT
    sum(1) AS impressions,
    city,
    browser
FROM
(
    SELECT
        ['Istanbul', 'Berlin', 'Bobruisk'] AS cities,
        ['Firefox', 'Chrome', 'Chrome'] AS browsers
)
ARRAY JOIN
    cities AS city,
    browsers AS browser
GROUP BY
    2,
    3
ORDER BY
    2,
    3
```

```response title=Response
┌─impressions─┬─city─────┬─browser─┐
│           1 │ Berlin   │ Chrome  │
│           1 │ Bobruisk │ Chrome  │
│           1 │ Istanbul │ Firefox │
└─────────────┴──────────┴─────────┘
```

**Using Tuple**

```sql title=Query
-- You can also use Tuple

SELECT
    sum(1) AS impressions,
    (array_expand_rows(array_zip(cities, browsers)) AS t).1 AS city,
    t.2 AS browser
FROM
(
    SELECT
        ['Istanbul', 'Berlin', 'Bobruisk'] AS cities,
        ['Firefox', 'Chrome', 'Chrome'] AS browsers
)
GROUP BY
    2,
    3
ORDER BY
    2,
    3
```

```response title=Response
┌─impressions─┬─city─────┬─browser─┐
│           1 │ Berlin   │ Chrome  │
│           1 │ Bobruisk │ Chrome  │
│           1 │ Istanbul │ Firefox │
└─────────────┴──────────┴─────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_ARRAYLAST_A51CD29E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the last element in the source array for which a lambda `func(x [, y1, y2, ... yN])` returns true, otherwise it returns a default value.
"#,
    syntax: r#"array_last(func(x[, y1, ..., yN]), source[, cond1, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [Lambda function](/reference/functions/regular-functions/overview#arrow-operator-and-lambda). - `source` — The source array to process. [`Array(T)`](/reference/data-types/array). - `[, cond1, ... , condN]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)."#,
    parameters: r#""#,
    returned_value: r#"Returns the last element of the source array for which `func` is true, otherwise returns the default value of `T`."#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_last(x, y -> x=y, ['a', 'b', 'c'], ['a', 'b', 'c'])
```

```response title=Response
c
```

**No match**

```sql title=Query
SELECT array_first(x, y -> x=y, [0, 1, 2], [3, 3, 3]) AS res, toTypeName(res)
```

```response title=Response
0 UInt8
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYLASTINDEX_24CC11D6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the index of the last element in the source array for which `func(x[, y1, y2, ... yN])` returns true, otherwise it returns '0'."#,
    syntax: r#"array_last_index(func(x[, y1, ..., yN]), source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array)
- `[, cond1_arr, ... , condN_arr]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns the index of the last element of the source array for which `func` is true, otherwise returns `0` [`UInt32`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_last_index(x, y -> x=y, ['a', 'b', 'c'], ['a', 'b', 'c']);
```

```response title=Response
3
```

**No match**

```sql title=Query
SELECT array_last_index(x, y -> x=y, ['a', 'b', 'c'], ['d', 'e', 'f']);
```

```response title=Response
0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYLASTORNULL_9AF06379: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the last element in the source array for which a lambda `func(x [, y1, y2, ... yN])` returns true, otherwise it returns `NULL`.
"#,
    syntax: r#"array_last_or_null(func(x[, y1, ..., yN]), source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x [, y1, ..., yN])` — A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [Lambda function](/reference/functions/regular-functions/overview#arrow-operator-and-lambda). - `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array). - `[, cond1_arr, ... , condN_arr]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)."#,
    parameters: r#""#,
    returned_value: r#"Returns the last element of the source array for which `λ` is not true, otherwise returns `NULL`."#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_last_or_null(x, y -> x=y, ['a', 'b', 'c'], ['a', 'b', 'c'])
```

```response title=Response
c
```

**No match**

```sql title=Query
SELECT array_last_or_null(x, y -> x=y, [0, 1, 2], [3, 3, 3]) AS res, toTypeName(res)
```

```response title=Response
NULL Nullable(UInt8)
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYMAP_3432CB8E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an array obtained from the original arrays by applying a lambda function to each element."#,
    syntax: r#"array_map(func, arr)"#,
    arguments: r#"- `func` — A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `arr` — N arrays to process. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array from the lambda results [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_map(x -> (x + 2), [1, 2, 3]) as res;
```

```response title=Response
[3, 4, 5]
```

**Creating a tuple of elements from different arrays**

```sql title=Query
SELECT array_map((x, y) -> (x, y), [1, 2, 3], [4, 5, 6]) AS res
```

```response title=Response
[(1, 4),(2, 5),(3, 6)]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYMAX_08719440: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the maximum element in the source array.

If a lambda function `func` is specified, returns the maximum element of the lambda results.
"#,
    syntax: r#"array_max([func(x[, y1, ..., yN])], source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — Optional. A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array)
- `[, cond1_arr, ... , condN_arr]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns the maximum element in the source array, or the maximum element of the lambda results if provided."#,
    examples: r#"**Basic example**

```sql title=Query
SELECT array_max([5, 3, 2, 7]);
```

```response title=Response
7
```

**Usage with lambda function**

```sql title=Query
SELECT array_max(x, y -> x/y, [4, 8, 12, 16], [1, 2, 1, 2]);
```

```response title=Response
12
```
"#,
    introduced_in: r#"21.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYMIN_BFE6C71D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the minimum element in the source array.

If a lambda function `func` is specified, returns the minimum element of the lambda results.
"#,
    syntax: r#"array_min([func(x[, y1, ..., yN])], source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — Optional. A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array)
- `cond1_arr, ...` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns the minimum element in the source array, or the minimum element of the lambda results if provided."#,
    examples: r#"**Basic example**

```sql title=Query
SELECT array_min([5, 3, 2, 7]);
```

```response title=Response
2
```

**Usage with lambda function**

```sql title=Query
SELECT array_min(x, y -> x/y, [4, 8, 12, 16], [1, 2, 1, 2]);
```

```response title=Response
4
```
"#,
    introduced_in: r#"21.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYPOPBACK_845C9DA2: FunctionDocumentation = FunctionDocumentation {
    description: r#"Removes the last element from the array."#,
    syntax: r#"array_remove_last(arr)"#,
    arguments: r#"- `arr` — The array for which to remove the last element from. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array identical to `arr` but without the last element of `arr` [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_remove_last([1, 2, 3]) AS res;
```

```response title=Response
[1, 2]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYPOPFRONT_747EC4B1: FunctionDocumentation = FunctionDocumentation {
    description: r#"Removes the first item from the array."#,
    syntax: r#"array_remove_first(arr)"#,
    arguments: r#"- `arr` — The array for which to remove the first element from. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array identical to `arr` but without the first element of `arr` [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_remove_first([1, 2, 3]) AS res;
```

```response title=Response
[2, 3]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYPRODUCT_EDC209F7: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the product of elements in the source array.

If a lambda function `func` is specified, returns the product of elements of the lambda results.
"#,
    syntax: r#"array_product([func(x[, y1, ..., yN])], source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — Optional. A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array)
- `[, cond1_arr, ... , condN_arr]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns the product of elements in the source array, or the product of elements of the lambda results if provided. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Basic example**

```sql title=Query
SELECT array_product([1, 2, 3, 4]);
```

```response title=Response
24
```

**Usage with lambda function**

```sql title=Query
SELECT array_product(x, y -> x+y, [2, 2], [2, 2]) AS res;
```

```response title=Response
16
```
"#,
    introduced_in: r#"21.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYPUSHBACK_4FA5697F: FunctionDocumentation = FunctionDocumentation {
    description: r#"Adds one item to the end of the array."#,
    syntax: r#"array_append(arr, x)"#,
    arguments: r#"- `arr` — The array for which to add value `x` to the end of. [`Array(T)`](/reference/data-types/array)
- `x` —
- Single value to add to the end of the array. [`Array(T)`](/reference/data-types/array).

:::note
- Only numbers can be added to an array with numbers, and only strings can be added to an array of strings.
- When adding numbers, the engine automatically sets the type of `x` for the data type of the array.
- Can be `NULL`. The function adds a `NULL` element to an array, and the type of array elements converts to `Nullable`.

For more information about the types of data, see [Data types](/reference/data-types).
:::
"#,
    parameters: r#""#,
    returned_value: r#"Returns an array identical to `arr` but with an additional value `x` at the end of the array [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_append(['a'], 'b') AS res;
```

```response title=Response
['a','b']
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYPUSHFRONT_3B1C37F2: FunctionDocumentation = FunctionDocumentation {
    description: r#"Adds one element to the beginning of the array."#,
    syntax: r#"array_prepend(arr, x)"#,
    arguments: r#"- `arr` — The array for which to add value `x` to the end of. [`Array(T)`](/reference/data-types/array). - `x` —
- Single value to add to the start of the array. [`Array(T)`](/reference/data-types/array).

:::note
- Only numbers can be added to an array with numbers, and only strings can be added to an array of strings.
- When adding numbers, the engine automatically sets the type of `x` for the data type of the array.
- Can be `NULL`. The function adds a `NULL` element to an array, and the type of array elements converts to `Nullable`.

For more information about the types of data, see [Data types](/reference/data-types).
:::
"#,
    parameters: r#""#,
    returned_value: r#"Returns an array identical to `arr` but with an additional value `x` at the beginning of the array [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_prepend(['b'], 'a') AS res;
```

```response title=Response
['a','b']
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYREMOVE_C350D492: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Removes all elements equal to a given value from an array.
NULLs are treated as equal."#,
    syntax: r#"array_remove(arr, elem)"#,
    arguments: r#"- `arr` — Array(T) - `elem` — T"#,
    parameters: r#""#,
    returned_value: r#"Returns a subset of the source array [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Example 1**

```sql title=Query
SELECT array_remove([1, 2, 2, 3], 2)
```

```response title=Response
[1, 3]
```

**Example 2**

```sql title=Query
SELECT array_remove(['a', NULL, 'b', NULL], NULL)
```

```response title=Response
['a', 'b']
```
"#,
    introduced_in: r#"25.11.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYRESIZE_FA62D6D1: FunctionDocumentation = FunctionDocumentation {
    description: r#"Changes the length of the array."#,
    syntax: r#"array_resize(arr, size[, extender])"#,
    arguments: r#"- `arr` — Array to resize. [`Array(T)`](/reference/data-types/array)
- `size` —
-The new length of the array.
If `size` is less than the original size of the array, the array is truncated from the right.
If `size` is larger than the initial size of the array, the array is extended to the right with `extender` values or default values for the data type of the array items.
 - `extender` — Value to use for extending the array. Can be `NULL`."#,
    parameters: r#""#,
    returned_value: r#"An array of length `size`. [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Example 1**

```sql title=Query
SELECT array_resize([1], 3);
```

```response title=Response
[1,0,0]
```

**Example 2**

```sql title=Query
SELECT array_resize([1], 3, NULL);
```

```response title=Response
[1,NULL,NULL]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYREVERSE_DFC709FA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Reverses the order of elements of a given array.

:::note
Function `reverse(arr)` performs the same functionality but works on other data-types
in addition to Arrays.
:::"#,
    syntax: r#"array_reverse(arr)"#,
    arguments: r#"- `arr` — The array to reverse. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array of the same size as the original array containing the elements in reverse order [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_reverse([1, 2, 3])
```

```response title=Response
[3,2,1]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYREVERSESORT_34277F46: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Sorts the elements of an array in descending order.
If a function `f` is specified, the provided array is sorted according to the result
of the function applied to the elements of the array, and then the sorted array is reversed.
If `f` accepts multiple arguments, the `array_sort_descending` function is passed several arrays that
the arguments of `func` will correspond to.

If the array to sort contains `-Inf`, `NULL`, `NaN`, or `Inf` they will be sorted in the following order:

1. `-Inf`
2. `Inf`
3. `NaN`
4. `NULL`

`array_sort_descending` is a [higher-order function](/reference/functions/regular-functions/overview#higher-order-functions).
"#,
    syntax: r#"array_sort_descending([f,] arr [, arr1, ... ,arrN])"#,
    arguments: r#"- `f(y1[, y2 ... yN])` — The lambda function to apply to elements of array `x`. - `arr` — An array to be sorted. [`Array(T)`](/reference/data-types/array) - `arr1, ..., arrN` — Optional. N additional arrays, in the case when `f` accepts multiple arguments."#,
    parameters: r#""#,
    returned_value: r#"Returns the array `x` sorted in descending order if no lambda function is provided, otherwise
it returns an array sorted according to the logic of the provided lambda function, and then reversed. [`Array(T)`](/reference/data-types/array)."#,
    examples: r#"**Example 1**

```sql title=Query
SELECT array_sort_descending((x, y) -> y, [4, 3, 5], ['a', 'b', 'c']) AS res;
```

```response title=Response
[5,3,4]
```

**Example 2**

```sql title=Query
SELECT array_sort_descending((x, y) -> -y, [4, 3, 5], [1, 2, 3]) AS res;
```

```response title=Response
[4,3,5]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYSHUFFLE_625C0993: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an array of the same size as the original array containing the elements in shuffled order.
Elements are reordered in such a way that each possible permutation of those elements has equal probability of appearance.

:::note
This function will not materialize constants.
:::
"#,
    syntax: r#"array_shuffle(arr [, seed])"#,
    arguments: r#"- `arr` — The array to shuffle. [`Array(T)`](/reference/data-types/array)
- `seed (optional)` — Optional. The seed to be used with random number generation. If not provided a random one is used. [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Array with elements shuffled [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Example without seed (unstable results)**

```sql title=Query
SELECT array_shuffle([1, 2, 3, 4]);
```

```response title=Response
[1,4,2,3]
```

**Example without seed (stable results)**

```sql title=Query
SELECT array_shuffle([1, 2, 3, 4], 41);
```

```response title=Response
[3,2,1,4]
```
"#,
    introduced_in: r#"23.2.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_ARRAYSLICE_327F68F8: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns a slice of the array, with `NULL` elements included.

The first argument may also be a [QBit](/sql-reference/data-types/qbit): the result is a QBit over the selected dimensions (a projection to a subset of dimensions). In that case `offset` and `length` must be constants, because the dimension of a QBit is part of its type, and the slice must select at least one dimension. A slice aligned to the QBit's stride-group boundaries keeps the stride and reuses the stored bit-plane streams without copying.
"#,
    syntax: r#"array_slice(arr, offset [, length])"#,
    arguments: r#"- `arr` — Array to slice. [`Array(T)`](/reference/data-types/array) or [`QBit`](/reference/data-types/qbit)
- `offset` — Indent from the edge of the array. A positive value indicates an offset on the left, and a negative value is an indent on the right. Numbering of the array items begins with `1`. [`(U)Int*`](/reference/data-types/int-uint)
- `length` — The length of the required slice. If you specify a negative value, the function returns an open slice `[offset, array_length - length]`. If you omit the value, the function returns the slice `[offset, the_end_of_array]`. [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a slice of the array with `length` elements from the specified `offset` [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_slice([1, 2, NULL, 4, 5], 2, 3) AS res;
```

```response title=Response
[2, NULL, 4]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYSORT_8D8B5E8A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Sorts the elements of the provided array in ascending order.
If a lambda function `f` is specified, sorting order is determined by the result of
the lambda applied to each element of the array.
If the lambda accepts multiple arguments, the `array_sort` function is passed several
arrays that the arguments of `f` will correspond to.

If the array to sort contains `-Inf`, `NULL`, `NaN`, or `Inf` they will be sorted in the following order:

1. `-Inf`
2. `Inf`
3. `NaN`
4. `NULL`

`array_sort` is a [higher-order function](/reference/functions/regular-functions/overview#higher-order-functions)."#,
    syntax: r#"array_sort([f,] arr [, arr1, ... ,arrN])"#,
    arguments: r#"- `f(y1[, y2 ... yN])` — The lambda function to apply to elements of array `x`. - `arr` — An array to be sorted. [`Array(T)`](/reference/data-types/array) - `arr1, ..., arrN` — Optional. N additional arrays, in the case when `f` accepts multiple arguments."#,
    parameters: r#""#,
    returned_value: r#"Returns the array `arr` sorted in ascending order if no lambda function is provided, otherwise
it returns an array sorted according to the logic of the provided lambda function. [`Array(T)`](/reference/data-types/array)."#,
    examples: r#"**Example 1**

```sql title=Query
SELECT array_sort([1, 3, 3, 0]);
```

```response title=Response
[0,1,3,3]
```

**Example 2**

```sql title=Query
SELECT array_sort(['hello', 'world', '!']);
```

```response title=Response
['!','hello','world']
```

**Example 3**

```sql title=Query
SELECT array_sort([1, nan, 2, NULL, 3, nan, -4, NULL, inf, -inf]);
```

```response title=Response
[-inf,-4,1,2,3,inf,nan,nan,NULL,NULL]
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYSTRINGCONCAT_CAA50898: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Concatenates string representations of values listed in the array with the provided separator, which is an optional parameter set to an empty string by default."#,
    syntax: r#"array_join_to_string(arr[, separator])"#,
    arguments: r#"- `arr` — The array to concatenate. [`Array(T)`](/reference/data-types/array)
- `separator` — Optional. Separator string. By default an empty string. [`const String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the concatenated string. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_join_to_string(['12/05/2021', '12:50:00'], ' ') AS DateString;
```

```response title=Response
┌─DateString──────────┐
│ 12/05/2021 12:50:00 │
└─────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String Splitting"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYSUM_17AD0DF2: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the sum of elements in the source array.

If a lambda function `func` is specified, returns the sum of elements of the lambda results.
"#,
    syntax: r#"array_sum([func(x[, y1, ..., yN])], source_arr[, cond1_arr, ... , condN_arr])"#,
    arguments: r#"- `func(x[, y1, ..., yN])` — Optional. A lambda function which operates on elements of the source array (`x`) and condition arrays (`y`). [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `source_arr` — The source array to process. [`Array(T)`](/reference/data-types/array)
- `, cond1_arr, ... , condN_arr]` — Optional. N condition arrays providing additional arguments to the lambda function. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns the sum of elements in the source array, or the sum of elements of the lambda results if provided."#,
    examples: r#"**Basic example**

```sql title=Query
SELECT array_sum([1, 2, 3, 4]);
```

```response title=Response
10
```

**Usage with lambda function**

```sql title=Query
SELECT array_sum(x, y -> x+y, [1, 1, 1, 1], [1, 1, 1, 1]);
```

```response title=Response
8
```
"#,
    introduced_in: r#"21.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_ARRAYUNION_DE60F62E: FunctionDocumentation = FunctionDocumentation {
    description: r#"Takes multiple arrays and returns an array which contains all elements that are present in one of the source arrays.The result contains only unique values."#,
    syntax: r#"array_union(arr1, arr2, ..., arrN)"#,
    arguments: r#"- `arrN` — N arrays from which to make the new array. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array with distinct elements from the source arrays [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
array_union([-2, 1], [10, 1], [-2], []) as num_example,
array_union(['hi'], [], ['hello', 'hi']) as str_example,
array_union([1, 3, NULL], [2, 3, NULL]) as null_example
```

```response title=Response
┌─num_example─┬─str_example────┬─null_example─┐
│ [10,-2,1]   │ ['hello','hi'] │ [3,2,1,NULL] │
└─────────────┴────────────────┴──────────────┘
```
"#,
    introduced_in: r#"24.10.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYUNIQ_8F6D08AA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
For a single argument passed, counts the number of different elements in the array.
For multiple arguments passed, it counts the number of different **tuples** made of elements at matching positions across multiple arrays.

For example `SELECT array_count_distinct([1,2], [3,4], [5,6])` will form the following tuples:
* Position 1: (1,3,5)
* Position 2: (2,4,6)

It will then count the number of unique tuples. In this case `2`.

All arrays passed must have the same length.

:::tip
If you want to get a list of unique items in an array, you can use `arrayReduce('groupUniqArray', arr)`.
:::"#,
    syntax: r#"array_count_distinct(arr1[, arr2, ..., arrN])"#,
    arguments: r#"- `arr1` — Array for which to count the number of unique elements. [`Array(T)`](/reference/data-types/array)
- `[, arr2, ..., arrN]` — Optional. Additional arrays used to count the number of unique tuples of elements at corresponding positions in multiple arrays. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"For a single argument returns the number of unique
elements. For multiple arguments returns the number of unique tuples made from
elements at corresponding positions across the arrays.
 [`UInt32`](/reference/data-types/int-uint)"#,
    examples: r#"**Single argument**

```sql title=Query
SELECT array_count_distinct([1, 1, 2, 2])
```

```response title=Response
2
```

**Multiple argument**

```sql title=Query
SELECT array_count_distinct([1, 2, 3, 1], [4, 5, 6, 4])
```

```response title=Response
3
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ARRAYZIP_56615B88: FunctionDocumentation = FunctionDocumentation {
    description: r#"Combines multiple arrays into a single array. The resulting array contains the corresponding elements of the source arrays grouped into tuples in the listed order of arguments."#,
    syntax: r#"array_zip(arr1, arr2, ... , arrN)"#,
    arguments: r#"- `arr1, arr2, ... , arrN` — N arrays to combine into a single array. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array with elements from the source arrays grouped in tuples. Data types in the tuple are the same as types of the input arrays and in the same order as arrays are passed [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_zip(['a', 'b', 'c'], [5, 2, 1]);
```

```response title=Response
[('a', 5), ('b', 2), ('c', 1)]
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ASCII_5B7F33BE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the ASCII code point of the first character of string `s` as an `Int32`."#,
    syntax: r#"ascii(s)"#,
    arguments: r#"- `s` — String input. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the ASCII code point of the first character. If `s` is empty, the result is `0`. If the first character is not an ASCII character or not part of the Latin-1 supplement range of UTF-16, the result is undefined. [`Int32`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT ascii('234')
```

```response title=Response
┌─ascii('234')─┐
│           50 │
└──────────────┘
```
"#,
    introduced_in: r#"22.11.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ASIN_62130E1B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the arcsine of the provided argument.
For arguments in the range `[-1, 1]` it returns the value in the range of `[-pi() / 2, pi() / 2]`.
"#,
    syntax: r#"asin(x)"#,
    arguments: r#"- `x` — Argument for which to calculate arcsine of. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the arcsine value of the provided argument `x` [`Float64`](/reference/data-types/float)"#,
    examples: r#"**inverse**

```sql title=Query
SELECT asin(1.0) = pi() / 2, sin(asin(1)), asin(sin(1))
```

```response title=Response
1 1 1
```

**float32**

```sql title=Query
SELECT toTypeName(asin(1.0::Float32))
```

```response title=Response
Float64
```

**nan**

```sql title=Query
SELECT asin(1.1), asin(-2), asin(inf), asin(nan)
```

```response title=Response
nan nan nan nan
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ASINH_F6CB8E42: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the inverse hyperbolic sine."#,
    syntax: r#"asinh(x)"#,
    arguments: r#"- `x` — Hyperbolic sine of angle. Values from the interval: `-∞ < x < +∞`. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the angle, in radians. Values from the interval: `-∞ < asinh(x) < +∞`. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT asinh(0)
```

```response title=Response
0
```
"#,
    introduced_in: r#"20.12.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ASSUMENOTNULL_5B8EF017: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the corresponding non-`Nullable` value for a value of type [`Nullable`](/reference/data-types/nullable).
If the original value is `NULL`, an arbitrary result can be returned.

See also: functions [`ifNull`](#ifNull) and [`coalesce`](#coalesce).
"#,
    syntax: r#"assume_not_null(x)"#,
    arguments: r#"- `x` — The original value of any nullable type. [`Nullable(T)`](/reference/data-types/nullable)"#,
    parameters: r#""#,
    returned_value: r#"Returns the non-nullable value, if the original value was not `NULL`, otherwise an arbitrary value, if the input value is `NULL`. [`Any`](/reference/data-types)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE t_null (x Int8, y Nullable(Int8))
ENGINE=ColumnStore()
ORDER BY x;

INSERT INTO t_null VALUES (1, NULL), (2, 3);

SELECT assume_not_null(y) FROM t_null;
SELECT toTypeName(assume_not_null(y)) FROM t_null;
```

```response title=Response
┌─assume_not_null(y)─┐
│                0 │
│                3 │
└──────────────────┘
┌─toTypeName(assume_not_null(y))─┐
│ Int8                         │
│ Int8                         │
└──────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Null"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ATAN_6D86BCDC: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the arc tangent of the argument."#,
    syntax: r#"atan(x)"#,
    arguments: r#"- `x` — The value for which to find arc tangent of. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the arc tangent of `x`. [`Float*`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT atan(1);
```

```response title=Response
0.7853981633974483
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ATAN2_CF36371C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the atan2 as the angle in the Euclidean plane, given in radians, between the positive x axis and the ray to the point `(x, y) ≠ (0, 0)`."#,
    syntax: r#"atan2(y, x)"#,
    arguments: r#"- `y` — y-coordinate of the point through which the ray passes. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`BFloat16`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)
- `x` — x-coordinate of the point through which the ray passes. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`BFloat16`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the angle `θ` such that `-π < θ ≤ π`, in radians [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT atan2(1, 1)
```

```response title=Response
0.7853981633974483
```
"#,
    introduced_in: r#"20.12.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ATANH_03D734A4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the inverse hyperbolic tangent."#,
    syntax: r#"atanh(x)"#,
    arguments: r#"- `x` — Hyperbolic tangent of angle. Values from the interval: -1 < x < 1. `(U)Int*`, `Float*` or `Decimal*`. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the angle, in radians. Values from the interval: -∞ < atanh(x) < +∞ [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT atanh(0)
```

```response title=Response
0
```
"#,
    introduced_in: r#"20.12.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_AVG_E322D423: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the arithmetic mean.
"#,
    syntax: r#"avg(x)"#,
    arguments: r#"- `x` — Input values. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the arithmetic mean, otherwise returns `NaN` if the input parameter `x` is empty. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT avg(x) FROM VALUES('x Int8', 0, 1, 2, 3, 4, 5);
```

```response title=Response
┌─avg(x)─┐
│    2.5 │
└────────┘
```

**Empty table returns NaN**

```sql title=Query
CREATE TABLE test (t UInt8) ENGINE = MemoryStore;

SELECT avg(t) FROM test;
```

```response title=Response
┌─avg(x)─┐
│    nan │
└────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_AVGWEIGHTED_0D48ECD6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the [weighted arithmetic mean](https://en.wikipedia.org/wiki/Weighted_arithmetic_mean).
"#,
    syntax: r#"avgWeighted(x, weight)"#,
    arguments: r#"- `x` — Values. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `weight` — Weights of the values. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `NaN` if all the weights are equal to 0 or the supplied weights parameter is empty, or the weighted mean otherwise. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT avgWeighted(x, w)
FROM VALUES('x Int8, w Int8', (4, 1), (1, 0), (10, 2))
```

```response title=Response
┌─avgWeighted(x, w)─┐
│                 8 │
└───────────────────┘
```

**Mixed integer and float weights**

```sql title=Query
SELECT avgWeighted(x, w)
FROM VALUES('x Int8, w Float64', (4, 1), (1, 0), (10, 2))
```

```response title=Response
┌─avgWeighted(x, w)─┐
│                 8 │
└───────────────────┘
```

**All weights are zero returns NaN**

```sql title=Query
SELECT avgWeighted(x, w)
FROM VALUES('x Int8, w Int8', (0, 0), (1, 0), (10, 0))
```

```response title=Response
┌─avgWeighted(x, w)─┐
│               nan │
└───────────────────┘
```

**Empty table returns NaN**

```sql title=Query
CREATE TABLE test (t UInt8) ENGINE = MemoryStore;
SELECT avgWeighted(t, t) FROM test
```

```response title=Response
┌─avgWeighted(t, t)─┐
│               nan │
└───────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_BASE64DECODE_72855BFA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Decodes a string from [Base64](https://en.wikipedia.org/wiki/Base64) representation, according to RFC 4648.
The whitespace characters space, tab (`\t`), line feed (`\n`), carriage return (`\r`), and form feed (`\f`) in the input are ignored. Vertical tab (`\v`) and any other characters outside the Base64 alphabet are rejected.
Throws an exception in case of error.
"#,
    syntax: r#"base64_decode(encoded)"#,
    arguments: r#"- `encoded` — String column or constant to decode. If the string is not valid Base64-encoded, an exception is thrown. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the decoded string. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT base64_decode('ZGF0YXN0cmVhbQ==');
```

```text
datastream
```
"#,
    introduced_in: r#"18.16.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BASE64ENCODE_D1F559EB: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Encodes a string using [Base64](https://en.wikipedia.org/wiki/Base64) representation, according to RFC 4648."#,
    syntax: r#"base64_encode(plaintext)"#,
    arguments: r#"- `plaintext` — Plaintext column or constant to decode. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a string containing the encoded value of the argument. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT base64_encode('datastream');
```

```text
ZGF0YXN0cmVhbQ==
```
"#,
    introduced_in: r#"18.16.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITAND_D35707C0: FunctionDocumentation = FunctionDocumentation {
    description: r#"Performs bitwise AND operation between two values."#,
    syntax: r#"bit_and(a, b)"#,
    arguments: r#"- `a` — First value. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `b` — Second value. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns the result of bitwise operation `a AND b`"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE bits
(
    `a` UInt8,
    `b` UInt8
)
ENGINE = MemoryStore;

INSERT INTO bits VALUES (0, 0), (0, 1), (1, 0), (1, 1);

SELECT
    a,
    b,
    bit_and(a, b)
FROM bits
```

```response title=Response
┌─a─┬─b─┬─bit_and(a, b)─┐
│ 0 │ 0 │            0 │
│ 0 │ 1 │            0 │
│ 1 │ 0 │            0 │
│ 1 │ 1 │            1 │
└───┴───┴──────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Bit"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITCOUNT_1694E35D: FunctionDocumentation = FunctionDocumentation {
    description: r#"Calculates the number of bits set to one in the binary representation of a number."#,
    syntax: r#"bit_count(x)"#,
    arguments: r#"- `x` — An integer or float value. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns the number of bits set to one in `x`. [`UInt8`](/reference/data-types/int-uint).

:::note
The function does not convert the input value to a larger type ([sign extension](https://en.wikipedia.org/wiki/Sign_extension)).
For example: `bit_count(to_uint8(-1)) = 8`.
:::"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT bin(333), bit_count(333);
```

```response title=Response
┌─bin(333)─────────┬─bit_count(333)─┐
│ 0000000101001101 │             5 │
└──────────────────┴───────────────┘
```
"#,
    introduced_in: r#"20.3.0"#,
    categories: r#"Bit"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITNOT_95541027: FunctionDocumentation = FunctionDocumentation {
    description: r#"Performs the bitwise NOT operation."#,
    syntax: r#"bit_not(a)"#,
    arguments: r#"- `a` — Value for which to apply bitwise NOT operation. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the result of `~a` i.e `a` with bits flipped."#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    CAST('5', 'UInt8') AS original,
    bin(original) AS original_binary,
    bit_not(original) AS result,
    bin(bit_not(original)) AS result_binary;
```

```response title=Response
┌─original─┬─original_binary─┬─result─┬─result_binary─┐
│        5 │ 00000101        │    250 │ 11111010      │
└──────────┴─────────────────┴────────┴───────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Bit"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITOR_A446F8F8: FunctionDocumentation = FunctionDocumentation {
    description: r#"Performs bitwise OR operation between two values."#,
    syntax: r#"bit_or(a, b)"#,
    arguments: r#"- `a` — First value. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `b` — Second value. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns the result of bitwise operation `a OR b`"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE bits
(
    `a` UInt8,
    `b` UInt8
)
ENGINE = MemoryStore;

INSERT INTO bits VALUES (0, 0), (0, 1), (1, 0), (1, 1);

SELECT
    a,
    b,
    bit_or(a, b)
FROM bits;
```

```response title=Response
┌─a─┬─b─┬─bit_or(a, b)─┐
│ 0 │ 0 │           0 │
│ 0 │ 1 │           1 │
│ 1 │ 0 │           1 │
│ 1 │ 1 │           1 │
└───┴───┴─────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Bit"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITSHIFTLEFT_5A5D96B3: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Shifts the binary representation of a value to the left by a specified number of bit positions.

A `FixedString` or a `String` is treated as a single multibyte value.

Bits of a `FixedString` value are lost as they are shifted out.
On the contrary, a `String` value is extended with additional bytes, so no bits are lost."#,
    syntax: r#"bit_shift_left(a, N)"#,
    arguments: r#"- `a` — A value to shift. [`(U)Int*`](/reference/data-types/int-uint) or [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring)
- `N` — The number of positions to shift. [`UInt8/16/32/64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns the shifted value with type equal to that of `a`."#,
    examples: r#"**Usage example with binary encoding**

```sql title=Query
SELECT 99 AS a, bin(a), bit_shift_left(a, 2) AS a_shifted, bin(a_shifted);
```

```response title=Response
┌──a─┬─bin(99)──┬─a_shifted─┬─bin(bit_shift_left(99, 2))─┐
│ 99 │ 01100011 │       140 │ 10001100                 │
└────┴──────────┴───────────┴──────────────────────────┘
```

**Usage example with hexadecimal encoding**

```sql title=Query
SELECT 'abc' AS a, hex_encode(a), bit_shift_left(a, 4) AS a_shifted, hex_encode(a_shifted);
```

```response title=Response
┌─a───┬─hex_encode('abc')─┬─a_shifted─┬─hex_encode(bit_shift_left('abc', 4))─┐
│ abc │ 616263     │ &0        │ 06162630                    │
└─────┴────────────┴───────────┴─────────────────────────────┘
```

**Usage example with Fixed String encoding**

```sql title=Query
SELECT to_fixed_string('abc', 3) AS a, hex_encode(a), bit_shift_left(a, 4) AS a_shifted, hex_encode(a_shifted);
```

```response title=Response
┌─a───┬─hex_encode(to_fixed_string('abc', 3))─┬─a_shifted─┬─hex_encode(bit_shift_left(to_fixed_string('abc', 3), 4))─┐
│ abc │ 616263                       │ &0        │ 162630                                        │
└─────┴──────────────────────────────┴───────────┴───────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Bit"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITSHIFTRIGHT_002AA75C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Shifts the binary representation of a value to the right by a specified number of bit positions.

A `FixedString` or a `String` is treated as a single multibyte value.

Bits of a `FixedString` value are lost as they are shifted out.
On the contrary, a `String` value is extended with additional bytes, so no bits are lost."#,
    syntax: r#"bit_shift_right(a, N)"#,
    arguments: r#"- `a` — A value to shift. [`(U)Int*`](/reference/data-types/int-uint) or [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring)
- `N` — The number of positions to shift. [`UInt8/16/32/64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns the shifted value with type equal to that of `a`."#,
    examples: r#"**Usage example with binary encoding**

```sql title=Query
SELECT 101 AS a, bin(a), bit_shift_right(a, 2) AS a_shifted, bin(a_shifted);
```

```response title=Response
┌───a─┬─bin(101)─┬─a_shifted─┬─bin(bit_shift_right(101, 2))─┐
│ 101 │ 01100101 │        25 │ 00011001                   │
└─────┴──────────┴───────────┴────────────────────────────┘
```

**Usage example with hexadecimal encoding**

```sql title=Query
SELECT 'abc' AS a, hex_encode(a), bit_shift_left(a, 4) AS a_shifted, hex_encode(a_shifted);
```

```response title=Response
┌─a───┬─hex_encode('abc')─┬─a_shifted─┬─hex_encode(bit_shift_right('abc', 12))─┐
│ abc │ 616263     │           │ 0616                          │
└─────┴────────────┴───────────┴───────────────────────────────┘
```

**Usage example with Fixed String encoding**

```sql title=Query
SELECT to_fixed_string('abc', 3) AS a, hex_encode(a), bit_shift_right(a, 12) AS a_shifted, hex_encode(a_shifted);
```

```response title=Response
┌─a───┬─hex_encode(to_fixed_string('abc', 3))─┬─a_shifted─┬─hex_encode(bit_shift_right(to_fixed_string('abc', 3), 12))─┐
│ abc │ 616263                       │           │ 000616                                          │
└─────┴──────────────────────────────┴───────────┴─────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Bit"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITXOR_42A57D41: FunctionDocumentation = FunctionDocumentation {
    description: r#"Performs bitwise exclusive or (XOR) operation between two values."#,
    syntax: r#"bit_xor(a, b)"#,
    arguments: r#"- `a` — First value. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `b` — Second value. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns the result of bitwise operation `a XOR b`"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE bits
(
    `a` UInt8,
    `b` UInt8
)
ENGINE = MemoryStore;

INSERT INTO bits VALUES (0, 0), (0, 1), (1, 0), (1, 1);

SELECT
    a,
    b,
    bit_xor(a, b)
FROM bits;
```

```response title=Response
┌─a─┬─b─┬─bit_xor(a, b)─┐
│ 0 │ 0 │            0 │
│ 0 │ 1 │            1 │
│ 1 │ 0 │            1 │
│ 1 │ 1 │            0 │
└───┴───┴──────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Bit"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_CASEWITHEXPRESSION_B5E99DD2: FunctionDocumentation = FunctionDocumentation {
    description: r#"This function is used internally by the query engine (for example by the query planner or by other functions) and is not part of the public interface. It should not be used directly and may change or be removed at any time."#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Internal"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_CAST_28392990: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a value to a specified data type.
Unlike the reinterpret function, CAST tries to generate the same value in the target type.
If that is not possible, an exception is raised.
"#,
    syntax: r#"CAST(x, T)
or CAST(x AS T)
or x::T"#,
    arguments: r#"- `x` — A value of any type. [`Any`](/reference/data-types)
- `T` — The target data type. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the converted value with the target data type. [`Any`](/reference/data-types)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT CAST(42, 'String')
```

```response title=Response
┌─CAST(42, 'String')─┐
│ 42                 │
└────────────────────┘
```

**Using AS syntax**

```sql title=Query
SELECT CAST('2025-01-01' AS Date)
```

```response title=Response
┌─CAST('2025-01-01', 'Date')─┐
│                 2025-01-01 │
└────────────────────────────┘
```

**Using :: syntax**

```sql title=Query
SELECT '123'::UInt32
```

```response title=Response
┌─CAST('123', 'UInt32')─┐
│                   123 │
└───────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_CEIL_6FEE666D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`floor`](#floor) but returns the smallest rounded number greater than or equal to `x`.
If rounding causes an overflow (for example, `ceil(255, -1)`), the result is undefined."#,
    syntax: r#"ceil(x[, N])"#,
    arguments: r#"- `x` — The value to round. [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`(U)Int*`](/reference/data-types/int-uint)
- `N` — Optional. The number of decimal places to round to. Defaults to zero, which means rounding to an integer. Can be negative. [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a rounded number of the same type as `x`. [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT ceil(123.45, 1) AS rounded
```

```response title=Response
┌─rounded─┐
│   123.5 │
└─────────┘
```

**Negative precision**

```sql title=Query
SELECT ceil(123.45, -1)
```

```response title=Response
┌─ceil(123.45, -1)─┐
│                 130 │
└─────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Rounding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_CHAR_A87DEB01: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns a string with length equal to the number of arguments passed where each byte
has the value of the corresponding argument. Accepts multiple arguments of numeric types.

If the value of the argument is out of range of the `UInt8` data type, then it is converted
to `UInt8` with potential rounding and overflow.
"#,
    syntax: r#"char(num1[, num2[, ...]])"#,
    arguments: r#"- `num1[, num2[, num3 ...]]` — Numerical arguments interpreted as integers. [`(U)Int8/16/32/64`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns a string of the given bytes. [`String`](/reference/data-types/string)"#,
    examples: r#"**Basic example**

```sql title=Query
SELECT char(104.1, 101, 108.9, 108.9, 111) AS hello;
```

```response title=Response
┌─hello─┐
│ hello │
└───────┘
```

**Constructing arbitrary encodings**

```sql title=Query
-- You can construct a string of arbitrary encoding by passing the corresponding bytes.
-- for example UTF8
SELECT char(0x63, 0x61, 0x66, 0xC3, 0xA9) AS word;
```

```response title=Response
┌─word─┐
│ café │
└──────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Encoding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_CITYHASH64_57A59E94: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Produces a 64-bit [CityHash](https://github.com/google/cityhash) hash value.

This is a fast non-cryptographic hash function.
It uses the CityHash algorithm for string parameters and implementation-specific fast non-cryptographic hash function for parameters with other data types.
The function uses the CityHash combinator to get the final results.

:::info
The cityhash64 function uses CityHash v1.0.2. Its output can differ from later versions of the algorithm.
:::

:::note
The calculated hash values may be equal for the same input values of different argument types.
This affects for example integer types of different size, named and unnamed `Tuple` with the same data, `Map` and the corresponding `Array(Tuple(key, value))` type with the same data.
:::"#,
    syntax: r#"cityhash64(arg1[, arg2, ...])"#,
    arguments: r#"- `arg1[, arg2, ...]` — A variable number of input arguments for which to compute the hash. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the computed hash of the input arguments. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"```sql
SELECT cityhash64('example');
```

```text
16922891387378773504
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Hash"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_COALESCE_F1154AE1: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the leftmost non-`NULL` argument.
"#,
    syntax: r#"coalesce(x[, y, ...])"#,
    arguments: r#"- `x[, y, ...]` — Any number of parameters of non-compound type. All parameters must be of mutually compatible data types. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the first non-`NULL` argument, otherwise `NULL`, if all arguments are `NULL`. [`Any`](/reference/data-types) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
-- Consider a list of contacts that may specify multiple ways to contact a customer.

CREATE TABLE aBook
(
    name String,
    mail Nullable(String),
    phone Nullable(String),
    telegram Nullable(UInt32)
)
ENGINE = ColumnStore
ORDER BY tuple();

INSERT INTO aBook VALUES ('client 1', NULL, '123-45-67', 123), ('client 2', NULL, NULL, NULL);

-- The mail and phone fields are of type String, but the telegram field is UInt32 so it needs to be converted to String.

-- Get the first available contact method for the customer from the contact list

SELECT name, coalesce(mail, phone, CAST(telegram,'Nullable(String)')) FROM aBook;
```

```response title=Response
┌─name─────┬─coalesce(mail, phone, CAST(telegram, 'Nullable(String)'))─┐
│ client 1 │ 123-45-67                                                 │
│ client 2 │ ᴺᵁᴸᴸ                                                      │
└──────────┴───────────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Null"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_CONCAT_414E7C8E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Concatenates the given arguments.

Arguments which are not of types [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring) are converted to strings using their default serialization.
As this decreases performance, it is not recommended to use non-String/FixedString arguments."#,
    syntax: r#"concat([s1, s2, ...])"#,
    arguments: r#"- `s1, s2, ...` — Any number of values of arbitrary type. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the String created by concatenating the arguments. If any of arguments is `NULL`, the function returns `NULL`. If there are no arguments, it returns an empty string. [`Nullable(String)`](/reference/data-types/nullable)"#,
    examples: r#"**String concatenation**

```sql title=Query
SELECT concat('Hello, ', 'World!')
```

```response title=Response
┌─concat('Hello, ', 'World!')─┐
│ Hello, World!               │
└─────────────────────────────┘
```

**Number concatenation**

```sql title=Query
SELECT concat(42, 144)
```

```response title=Response
┌─concat(42, 144)─┐
│ 42144           │
└─────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_CORR_69112766: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the [Pearson correlation coefficient](https://en.wikipedia.org/wiki/Pearson_correlation_coefficient):

$$
\frac{\Sigma{(x - \bar{x})(y - \bar{y})}}{\sqrt{\Sigma{(x - \bar{x})^2} * \Sigma{(y - \bar{y})^2}}}
$$

<br/>

:::note
This function uses a numerically unstable algorithm. If you need [numerical stability](https://en.wikipedia.org/wiki/Numerical_stability) in calculations, use the [`corrStable`](/reference/functions/aggregate-functions/corrStable) function. It is slower but provides a more accurate result.
:::
"#,
    syntax: r#"corr(x, y)"#,
    arguments: r#"- `x` — First variable. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `y` — Second variable. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns the Pearson correlation coefficient. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Basic correlation calculation**

```sql title=Query
DROP TABLE IF EXISTS series;
CREATE TABLE series
(
    i UInt32,
    x_value Float64,
    y_value Float64
)
ENGINE = MemoryStore;
INSERT INTO series(i, x_value, y_value) VALUES (1, 5.6, -4.4),(2, -9.6, 3),(3, -1.3, -4),(4, 5.3, 9.7),(5, 4.4, 0.037),(6, -8.6, -7.8),(7, 5.1, 9.3),(8, 7.9, -3.6),(9, -8.2, 0.62),(10, -3, 7.3);

SELECT corr(x_value, y_value)
FROM series
```

```response title=Response
┌─corr(x_value, y_value)─┐
│     0.1730265755453256 │
└────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_COS_4D00D79B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the cosine of the argument."#,
    syntax: r#"cos(x)"#,
    arguments: r#"- `x` — The angle in radians. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the cosine of `x`. [`Float*`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT cos(0);
```

```response title=Response
1
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_COSH_1A9B5EE1: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the hyperbolic cosine of the argument."#,
    syntax: r#"cosh(x)"#,
    arguments: r#"- `x` — The angle, in radians. Values from the interval: `-∞ < x < +∞`. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns values from the interval: `1 ≤ cosh(x) < +∞` [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT cosh(0)
```

```response title=Response
1
```
"#,
    introduced_in: r#"20.12.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_COUNT_E2942A04: FunctionDocumentation = FunctionDocumentation {
    description: r#"Counts rows with `count()` or `count(*)`. With `count(expr)`, rows whose Nullable argument is NULL are skipped. `COUNT(DISTINCT expr)` counts distinct argument values. The result is UInt64, including zero for an empty input."#,
    syntax: r#"count([expr])"#,
    arguments: r#"- `expr` — Optional. An expression. The function counts how many times this expression returned not null. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns the a row count if the function is called without parameters, otherwise returns a count of how many times the passed expression returned not null. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"```sql
SELECT count(), count(number), count(DISTINCT number % 3) FROM numbers(5);
```

```text
5	5	3
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_COUNTEQUAL_FBFE1ECB: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the number of elements in the array equal to `x`. Equivalent to `array_count(elem -> elem = x, arr)`.

`NULL` elements are handled as separate values."#,
    syntax: r#"array_count_equal(arr, x)"#,
    arguments: r#"- `arr` — Array to search. [`Array(T)`](/reference/data-types/array)
- `x` — Value in the array to count. Any type."#,
    parameters: r#""#,
    returned_value: r#"Returns the number of elements in the array equal to `x` [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT array_count_equal([1, 2, NULL, NULL], NULL)
```

```response title=Response
2
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_COVARPOP_8D4446A9: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the population covariance:

$$
\frac{\Sigma{(x - \bar{x})(y - \bar{y})}}{n}
$$

<br/>

:::note
This function uses a numerically unstable algorithm. If you need [numerical stability](https://en.wikipedia.org/wiki/Numerical_stability) in calculations, use the [`covarPopStable`](/reference/functions/aggregate-functions/covarPopStable) function. It works slower but provides a lower computational error.
:::
"#,
    syntax: r#"covarPop(x, y)"#,
    arguments: r#"- `x` — First variable. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)
- `y` — Second variable. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the population covariance between `x` and `y`. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Basic population covariance calculation**

```sql title=Query
DROP TABLE IF EXISTS series;
CREATE TABLE series(i UInt32, x_value Float64, y_value Float64) ENGINE = MemoryStore;
INSERT INTO series(i, x_value, y_value) VALUES (1, 5.6, -4.4),(2, -9.6, 3),(3, -1.3, -4),(4, 5.3, 9.7),(5, 4.4, 0.037),(6, -8.6, -7.8),(7, 5.1, 9.3),(8, 7.9, -3.6),(9, -8.2, 0.62),(10, -3, 7.3);

SELECT covarPop(x_value, y_value)
FROM series
```

```response title=Response
┌─covarPop(x_value, y_value)─┐
│                   6.485648 │
└────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_COVARSAMP_19F0A50D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the sample covariance:

$$
\frac{\Sigma{(x - \bar{x})(y - \bar{y})}}{n - 1}
$$

:::note
This function uses a numerically unstable algorithm. If you need [numerical stability](https://en.wikipedia.org/wiki/Numerical_stability) in calculations, use the [`covarSampStable`](/reference/functions/aggregate-functions/covarSampStable) function.
It works slower but provides a lower computational error.
:::
"#,
    syntax: r#"covarSamp(x, y)"#,
    arguments: r#"- `x` — First variable. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)
- `y` — Second variable. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the sample covariance between `x` and `y`. For `n <= 1`, `nan` is returned. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Basic sample covariance calculation**

```sql title=Query
DROP TABLE IF EXISTS series;
CREATE TABLE series(i UInt32, x_value Float64, y_value Float64) ENGINE = MemoryStore;
INSERT INTO series(i, x_value, y_value) VALUES (1, 5.6,-4.4),(2, -9.6,3),(3, -1.3,-4),(4, 5.3,9.7),(5, 4.4,0.037),(6, -8.6,-7.8),(7, 5.1,9.3),(8, 7.9,-3.6),(9, -8.2,0.62),(10, -3,7.3);

SELECT covarSamp(x_value, y_value)
FROM series
```

```response title=Response
┌─covarSamp(x_value, y_value)─┐
│           7.206275555555556 │
└─────────────────────────────┘
```

**Single value returns NaN**

```sql title=Query
SELECT covarSamp(x_value, y_value)
FROM series LIMIT 1
```

```response title=Response
┌─covarSamp(x_value, y_value)─┐
│                         nan │
└─────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_CUME_DIST_12B72931: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes the cumulative distribution of a value within a group of values, i.e., the percentage of rows with values less than or equal to the current row's value. Can be used to determine relative standing of a value within a partition.

**Syntax**

```sql
cume_dist ()
  OVER ([[PARTITION BY grouping_column] [ORDER BY sorting_column]
        [RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]] | [window_name])
FROM table_name
WINDOW window_name as ([PARTITION BY grouping_column] [ORDER BY sorting_column] RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
```

The default and required window frame definition is `RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING`.

For more detail on window function syntax see: [Window Functions - Syntax](/reference/functions/window-functions/index#syntax).

**Returned value**

- The relative rank of the current row. The return type is Float64 in the range [0, 1]. [Float64](/reference/data-types/float).

**Example**

The following example calculates the cumulative distribution of salaries within a team:

```sql title="Query"
CREATE TABLE salaries
(
    `team` String,
    `player` String,
    `salary` UInt32,
    `position` String
)
Engine = MemoryStore;

INSERT INTO salaries FORMAT sql_values
    ('Port Elizabeth Barbarians', 'Gary Chen', 195000, 'F'),
    ('New Coreystad Archdukes', 'Charles Juarez', 190000, 'F'),
    ('Port Elizabeth Barbarians', 'Michael Stanley', 150000, 'D'),
    ('New Coreystad Archdukes', 'Scott Harrison', 150000, 'D'),
    ('Port Elizabeth Barbarians', 'Robert George', 195000, 'M'),
    ('South Hampton Seagulls', 'Douglas Benson', 150000, 'M'),
    ('South Hampton Seagulls', 'James Henderson', 140000, 'M');
```

```sql title="Query"
SELECT player, salary,
       cume_dist() OVER (ORDER BY salary DESC) AS cume_dist
FROM salaries;
```

```response title="Response"
   ┌─player──────────┬─salary─┬───────────cume_dist─┐
1. │ Robert George   │ 195000 │  0.2857142857142857 │
2. │ Gary Chen       │ 195000 │  0.2857142857142857 │
3. │ Charles Juarez  │ 190000 │ 0.42857142857142855 │
4. │ Douglas Benson  │ 150000 │  0.8571428571428571 │
5. │ Michael Stanley │ 150000 │  0.8571428571428571 │
6. │ Scott Harrison  │ 150000 │  0.8571428571428571 │
7. │ James Henderson │ 140000 │                   1 │
   └─────────────────┴────────┴─────────────────────┘
```

**Implementation Details**

The `cume_dist()` function calculates the relative position using the following formula:

```text
cume_dist = (number of rows ≤ current row value) / (total number of rows in partition)
```

Rows with equal values (peers) receive the same cumulative distribution value, which corresponds to the highest position of the peer group."#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_CURRENTDATABASE_C29416A7: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the name of the current database.
Useful in table engine parameters of `CREATE TABLE` queries where you need to specify the database.

Also see the [`SET` statement](/reference/statements/use).
"#,
    syntax: r#"current_database()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Returns the current database name. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT current_database()
```

```response title=Response
┌─current_database()─┐
│ default           │
└───────────────────┘
```

**SQL standard syntax without parentheses**

```sql title=Query
SELECT CURRENT_DATABASE
```

```response title=Response
┌─CURRENT_DATABASE─┐
│ default          │
└──────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Other"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_DATE_633A6C7A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts the argument to the Date data type. This is a MySQL compatibility alias for `to_date`. It behaves the same as `to_date`.
"#,
    syntax: r#"date(expr)"#,
    arguments: r#"- `expr` — The value to convert. [`String`](/reference/data-types/string) or [`UInt32`](/reference/data-types/int-uint) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Date value. [`Date`](/reference/data-types/date)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT date('2023-01-01')
```

```response title=Response
2023-01-01
```
"#,
    introduced_in: r#"21.2.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_DATEDIFF_388150D2: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the count of the specified `unit` boundaries crossed between the `startdate` and the `enddate`.
The difference is calculated using relative units. For example, the difference between 2021-12-29 and 2022-01-01 is 3 days for unit day
(see [`toRelativeDayNum`](#toRelativeDayNum)), 1 month for unit month (see [`toRelativeMonthNum`](#toRelativeMonthNum)) and 1 year for unit year
(see [`toRelativeYearNum`](#toRelativeYearNum)).

If the unit `week` was specified, then `date_diff` assumes that weeks start on Monday.
Note that this behavior is different from that of function `toWeek()` in which weeks start by default on Sunday.

For an alternative to `date_diff`, see function [`age`](#age).
"#,
    syntax: r#"date_diff(unit, startdate, enddate[, timezone])"#,
    arguments: r#"- `unit` — The type of interval for result.

| Unit        | Possible values                           |
|-------------|-------------------------------------------|
| nanosecond  | `nanosecond`, `nanoseconds`, `ns`         |
| microsecond | `microsecond`, `microseconds`, `us`, `u`  |
| millisecond | `millisecond`, `milliseconds`, `ms`       |
| second      | `second`, `seconds`, `ss`, `s`            |
| minute      | `minute`, `minutes`, `mi`, `n`            |
| hour        | `hour`, `hours`, `hh`, `h`                |
| day         | `day`, `days`, `dd`, `d`                  |
| week        | `week`, `weeks`, `wk`, `ww`               |
| month       | `month`, `months`, `mm`, `m`              |
| quarter     | `quarter`, `quarters`, `qq`, `q`          |
| year        | `year`, `years`, `yyyy`, `yy`             |
 - `startdate` — The first time value to subtract (the subtrahend). [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `enddate` — The second time value to subtract from (the minuend). [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `timezone` — Optional. Timezone name. If specified, it is applied to both `startdate` and `enddate`. If not specified, timezones of `startdate` and `enddate` are used. If they are not the same, the result is unspecified. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the difference between `enddate` and `startdate` expressed in `unit`. [`Int64`](/reference/data-types/int-uint)"#,
    examples: r#"**Calculate date difference in hours**

```sql title=Query
SELECT date_diff('hour', to_datetime('2018-01-01 22:00:00'), to_datetime('2018-01-02 23:00:00')) AS res
```

```response title=Response
┌─res─┐
│  25 │
└─────┘
```

**Calculate date difference in different units**

```sql title=Query
SELECT
    to_date('2022-01-01') AS e,
    to_date('2021-12-29') AS s,
    date_diff('day', s, e) AS day_diff,
    date_diff('month', s, e) AS month_diff,
    date_diff('year', s, e) AS year_diff
```

```response title=Response
┌──────────e─┬──────────s─┬─day_diff─┬─month_diff─┬─year_diff─┐
│ 2022-01-01 │ 2021-12-29 │        3 │          1 │         1 │
└────────────┴────────────┴──────────┴────────────┴───────────┘
```
"#,
    introduced_in: r#"23.4.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_DAY_5B1D59B5: FunctionDocumentation = FunctionDocumentation {
    description: r#""#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#""#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_DEFAULTVALUEOFTYPENAME_A20ACDF6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the default value for the given type name.
"#,
    syntax: r#"default_value_for_type(type)"#,
    arguments: r#"- `type` — A string representing a type name. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the default value for the given type name: `0` for numbers, an empty string for strings, or `NULL` for Nullable [`UInt8`](/reference/data-types/int-uint) or [`String`](/reference/data-types/string) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT default_value_for_type('Int8');
```

```response title=Response
┌─default_value_for_type('Int8')─┐
│                              0 │
└────────────────────────────────┘
```

**Nullable example**

```sql title=Query
SELECT default_value_for_type('Nullable(Int8)');
```

```response title=Response
┌─default_value_for_type('Nullable(Int8)')─┐
│                                     ᴺᵁᴸᴸ │
└──────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Other"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_DEGREES_18DAEE01: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts radians to degrees."#,
    syntax: r#"degrees(x)"#,
    arguments: r#"- `x` — Input in radians. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the value of `x` in degrees. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT degrees(3.141592653589793)
```

```response title=Response
180
```
"#,
    introduced_in: r#"22.2.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_DENSE_RANK_00E2AD36: FunctionDocumentation = FunctionDocumentation {
    description: r#""#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#""#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_DENSERANK_E63FCABB: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Ranks the current row within its partition without gaps. In other words, if the value of any new row encountered is equal to the value of one of the previous rows then it will receive the next successive rank without any gaps in ranking.

The [rank](/reference/functions/window-functions/rank) function provides the same behaviour, but with gaps in ranking.

**Syntax**

Alias: `denseRank` (case-sensitive)

```sql
dense_rank ()
  OVER ([[PARTITION BY grouping_column] [ORDER BY sorting_column]
        [ROWS, RANGE, or GROUPS expression_to_bound_rows_withing_the_group]] | [window_name])
FROM table_name
WINDOW window_name as ([[PARTITION BY grouping_column] [ORDER BY sorting_column])
```

For more detail on window function syntax see: [Window Functions - Syntax](/reference/functions/window-functions/index#syntax).

**Returned value**

- A number for the current row within its partition, without gaps in ranking. [UInt64](/reference/data-types/int-uint).

**Example**


```sql title="Query"
CREATE TABLE salaries
(
    `team` String,
    `player` String,
    `salary` UInt32,
    `position` String
)
Engine = MemoryStore;

INSERT INTO salaries FORMAT sql_values
    ('Port Elizabeth Barbarians', 'Gary Chen', 195000, 'F'),
    ('New Coreystad Archdukes', 'Charles Juarez', 190000, 'F'),
    ('Port Elizabeth Barbarians', 'Michael Stanley', 150000, 'D'),
    ('New Coreystad Archdukes', 'Scott Harrison', 150000, 'D'),
    ('Port Elizabeth Barbarians', 'Robert George', 195000, 'M'),
    ('South Hampton Seagulls', 'Douglas Benson', 150000, 'M'),
    ('South Hampton Seagulls', 'James Henderson', 140000, 'M');
```

```sql title="Query"
SELECT player, salary,
       dense_rank() OVER (ORDER BY salary DESC) AS dense_rank
FROM salaries;
```

```response title="Response"
   ┌─player──────────┬─salary─┬─dense_rank─┐
1. │ Gary Chen       │ 195000 │          1 │
2. │ Robert George   │ 195000 │          1 │
3. │ Charles Juarez  │ 190000 │          2 │
4. │ Michael Stanley │ 150000 │          3 │
5. │ Douglas Benson  │ 150000 │          3 │
6. │ Scott Harrison  │ 150000 │          3 │
7. │ James Henderson │ 140000 │          4 │
   └─────────────────┴────────┴────────────┘
```"#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_DYNAMICTYPE_82AAFD80: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the variant type name for each row of a `Dynamic` column.

For rows containing NULL, the function returns 'None'. For all other rows, it returns the actual data type
stored in that row of the Dynamic column (e.g., 'Int64', 'String', 'Array(Int64)')."#,
    syntax: r#"dynamic_type(dynamic)"#,
    arguments: r#"- `dynamic` — Dynamic column to inspect. [`Dynamic`](/reference/data-types/dynamic)"#,
    parameters: r#""#,
    returned_value: r#"Returns the type name of the value stored in each row, or 'None' for NULL values. [`String`](/reference/data-types/string)"#,
    examples: r#"**Inspecting types in Dynamic column**

```sql title=Query
CREATE TABLE test (d Dynamic) ENGINE = MemoryStore;
INSERT INTO test VALUES (NULL), (42), ('Hello, World!'), ([1, 2, 3]);
SELECT d, dynamic_type(d) FROM test;
```

```response title=Response
┌─d─────────────┬─dynamic_type(d)─┐
│ ᴺᵁᴸᴸ          │ None           │
│ 42            │ Int64          │
│ Hello, World! │ String         │
│ [1,2,3]       │ Array(Int64)   │
└───────────────┴────────────────┘
```
"#,
    introduced_in: r#"24.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_E_E1671797: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns Euler's constant (e)."#,
    syntax: r#"e()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Returns Euler's constant [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT e();
```

```response title=Response
2.718281828459045
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_EMPTY_A2E4822A: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns 1 when the input contains no bytes or elements, otherwise 0. Accepts String, FixedString, Array, and Map values."#,
    syntax: r#"is_empty(arr)"#,
    arguments: r#"- `arr` — Input string, fixed string, array, or map."#,
    parameters: r#""#,
    returned_value: r#"Returns `1` for an empty array or `0` for a non-empty array [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT is_empty([]);
```

```response title=Response
1
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ENDSWITH_268FFFC7: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks whether a string ends with the provided suffix."#,
    syntax: r#"ends_with(s, suffix)"#,
    arguments: r#"- `s` — String to check. [`String`](/reference/data-types/string)
- `suffix` — Suffix to check for. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if `s` ends with `suffix`, otherwise `0`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"```sql
SELECT ends_with('DataStream', 'Stream');
```

```text
1
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_EXP_B0AB0254: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns e raised to the power of `x`, where `x` is the given argument to the function."#,
    syntax: r#"exp(x)"#,
    arguments: r#"- `x` — The exponent. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns `e^x` [`Float*`](/reference/data-types/float)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT round(exp(-1), 4)
```

```response title=Response
┌─round(exp(-1), 4)─┐
│            0.3679 │
└───────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_EXTRACT_3E40063E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Extracts the first match of a regular expression in a string.
If 'haystack' doesn't match 'pattern', an empty string is returned.

This function uses the RE2 regular expression library. Please refer to [re2](https://github.com/google/re2/wiki/Syntax) for supported syntax.

If the regular expression has capturing groups (sub-patterns), the function matches the input string against the first capturing group.
"#,
    syntax: r#"regex_extract(haystack, pattern)"#,
    arguments: r#"- `haystack` — String from which to extract. [`String`](/reference/data-types/string)
- `pattern` — Regular expression, typically containing a capturing group. [`const String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns extracted fragment as a string. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT regex_extract('test@datastream.com', '.*@(.*)$');
```

```text
datastream.com
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String Search"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_EXTRACTALL_EFBF5430: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`regex_extract`](#regex_extract), but returns an array of all matches of a regular expression in a string.
If 'haystack' doesn't match the 'pattern' regex, an empty array is returned.

If the regular expression has capturing groups (sub-patterns), the function matches the input string against the first capturing group.
"#,
    syntax: r#"regex_extract_all(haystack, pattern)"#,
    arguments: r#"- `haystack` — String from which to extract fragments. [`String`](/reference/data-types/string)
- `pattern` — Regular expression, optionally containing capturing groups. [`const String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns array of extracted fragments. [`Array(String)`](/reference/data-types/array)"#,
    examples: r#"**Extract all numbers**

```sql title=Query
SELECT regex_extract_all('hello 123 world 456', '[0-9]+')
```

```response title=Response
┌─regex_extract_all('hello 123 world 456', '[0-9]+')─┐
│ ['123','456']                               │
└─────────────────────────────────────────────┘
```

**Extract using capturing group**

```sql title=Query
SELECT regex_extract_all('test@example.com, user@domain.org', '([a-zA-Z0-9]+)@')
```

```response title=Response
┌─regex_extract_all('test@example.com, user@domain.org', '([a-zA-Z0-9]+)@')─┐
│ ['test','user']                                                    │
└────────────────────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String Search"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_EXTRACTGROUPS_4C521CCA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Extracts the capturing groups from the first substring matched by a regular expression. To extract groups from all matches, use [`extractAllGroupsHorizontal`](#extractAllGroupsHorizontal) or [`extractAllGroupsVertical`](/reference/functions/regular-functions/splitting-merging-functions#extractAllGroupsVertical).
"#,
    syntax: r#"regex_extract_groups(s, regexp)"#,
    arguments: r#"- `s` — Input string to extract from. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring)
- `regexp` — Regular expression. Must contain at least one capturing group. Constant. [`const String`](/reference/data-types/string) or [`const FixedString`](/reference/data-types/fixedstring)"#,
    parameters: r#""#,
    returned_value: r#"If the regular expression matches, returns an array containing the captured groups (`1` to `N`, where `N` is the number of capturing groups in `regexp`) of the first match. If there is no match, returns an empty array. [`Array(String)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH '< Server: nginx
< Date: Tue, 22 Jan 2019 00:26:14 GMT
< Content-Type: text/html; charset=UTF-8
< Connection: keep-alive
' AS s
SELECT regex_extract_groups(s, '< ([\\w\\-]+): ([^\\r\\n]+)');
```

```response title=Response
['Server','nginx']
```
"#,
    introduced_in: r#"20.5.0"#,
    categories: r#"String Search"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_EXTRACTKEYVALUEPAIRS_A52894F4: FunctionDocumentation = FunctionDocumentation {
    description: r#"Extracts key-value pairs from any string. The string does not need to be 100% structured in a key value pair format;

It can contain noise (e.g. log files). The key-value pair format to be interpreted should be specified via function arguments.

A key-value pair consists of a key followed by a `key_value_delimiter` and a value. Quoted keys and values are also supported. Key value pairs must be separated by pair delimiters.

**Syntax**
```sql
map_from_string(data, [key_value_delimiter], [pair_delimiter], [quoting_character], [unexpected_quoting_character_strategy])
```

**Arguments**
- `data` - String to extract key-value pairs from. [String](/reference/data-types/string) or [FixedString](/reference/data-types/fixedstring).
- `key_value_delimiter` - Character to be used as delimiter between the key and the value. Defaults to `:`. [String](/reference/data-types/string) or [FixedString](/reference/data-types/fixedstring).
- `pair_delimiters` - Set of character to be used as delimiters between pairs. Defaults to `\space`, `,` and `;`. [String](/reference/data-types/string) or [FixedString](/reference/data-types/fixedstring).
- `quoting_character` - Character to be used as quoting character. Defaults to `"`. [String](/reference/data-types/string) or [FixedString](/reference/data-types/fixedstring).
- `unexpected_quoting_character_strategy` - Strategy to handle quoting characters in unexpected places during `read_key` and `read_value` phase. Possible values: `invalid`, `accept` and `promote`. Invalid will discard key/value and transition back to `WAITING_KEY` state. Accept will treat it as a normal character. Promote will transition to `READ_QUOTED_{KEY/VALUE}` state and start from next character. The default value is `PROMOTE`

**Returned values**
- The extracted key-value pairs in a Map(String, String).

**Examples**

Query:

**Simple case**
```sql
arthur :) select map_from_string('name:neymar, age:31 team:psg,nationality:brazil') as kv

SELECT map_from_string('name:neymar, age:31 team:psg,nationality:brazil') as kv

Query id: f9e0ca6f-3178-4ee2-aa2c-a5517abb9cee

┌─kv──────────────────────────────────────────────────────────────────────┐
│ {'name':'neymar','age':'31','team':'psg','nationality':'brazil'}        │
└─────────────────────────────────────────────────────────────────────────┘
```

**Single quote as quoting character**
```sql
arthur :) select map_from_string('name:\'neymar\';\'age\':31;team:psg;nationality:brazil,last_key:last_value', ':', ';,', '\'') as kv

SELECT map_from_string('name:\'neymar\';\'age\':31;team:psg;nationality:brazil,last_key:last_value', ':', ';,', '\'') as kv

Query id: 0e22bf6b-9844-414a-99dc-32bf647abd5e

┌─kv───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│ {'name':'neymar','age':'31','team':'psg','nationality':'brazil','last_key':'last_value'}                                 │
└──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

unexpected_quoting_character_strategy examples:

unexpected_quoting_character_strategy=invalid

```sql
SELECT map_from_string('name"abc:5', ':', ' ,;', '\"', 'INVALID') as kv;
```

```text
┌─kv────────────────┐
│ {'abc':'5'}       │
└───────────────────┘
```

```sql
SELECT map_from_string('name"abc":5', ':', ' ,;', '\"', 'INVALID') as kv;
```

```text
┌─kv──┐
│ {}  │
└─────┘
```

unexpected_quoting_character_strategy=accept

```sql
SELECT map_from_string('name"abc:5', ':', ' ,;', '\"', 'ACCEPT') as kv;
```

```text
┌─kv────────────────┐
│ {'name"abc':'5'}  │
└───────────────────┘
```

```sql
SELECT map_from_string('name"abc":5', ':', ' ,;', '\"', 'ACCEPT') as kv;
```

```text
┌─kv─────────────────┐
│ {'name"abc"':'5'}  │
└────────────────────┘
```

unexpected_quoting_character_strategy=promote

```sql
SELECT map_from_string('name"abc:5', ':', ' ,;', '\"', 'PROMOTE') as kv;
```

```text
┌─kv──┐
│ {}  │
└─────┘
```

```sql
SELECT map_from_string('name"abc":5', ':', ' ,;', '\"', 'PROMOTE') as kv;
```

```text
┌─kv───────────┐
│ {'abc':'5'}  │
└──────────────┘
```

**Escape sequences without escape sequences support**
```sql
arthur :) select map_from_string('age:a\\x0A\\n\\0') as kv

SELECT map_from_string('age:a\\x0A\\n\\0') AS kv

Query id: e9fd26ee-b41f-4a11-b17f-25af6fd5d356

┌─kv─────────────────────┐
│ {'age':'a\\x0A\\n\\0'} │
└────────────────────────┘
```"#,
    syntax: r#"map_from_string(data, [key_value_delimiter], [pair_delimiter], [quoting_character], [unexpected_quoting_character_strategy])"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#"23.4.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

#[allow(dead_code)]
pub static DOC_FILE_8C7DD922: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Reads a file as a string and loads the data into the specified column.
The file content is not interpreted.

Also see the [`file`](/reference/functions/table-functions/file) table function.
"#,
    syntax: r#"file(path[, default])"#,
    arguments: r#"- `path` — The path of the file relative to the `user_files_path`. Supports wildcards `*`, `**`, `?`, `{abc,def}` and `{N..M}` where `N`, `M` are numbers and `'abc', 'def'` are strings. [`String`](/reference/data-types/string)
- `default` — The value returned if the file does not exist or cannot be accessed. [`String`](/reference/data-types/string) or [`NULL`](/reference/syntax#null)"#,
    parameters: r#""#,
    returned_value: r#"Returns the file content as a string. [`String`](/reference/data-types/string)"#,
    examples: r#"**Insert files into a table**

```sql title=Query
INSERT INTO table SELECT file('a.txt'), file('b.txt');
```
"#,
    introduced_in: r#"21.3.0"#,
    categories: r#"Other"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_FINALIZEAGGREGATION_09555B2E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Given an aggregation state, this function returns the result of aggregation (or the finalized state when using a [-State](/reference/functions/aggregate-functions/combinators#-state) combinator)."#,
    syntax: r#"finalize_aggregation(state)"#,
    arguments: r#"- `state` — State of aggregation. [`AggregateFunction`](/reference/data-types/aggregatefunction)"#,
    parameters: r#""#,
    returned_value: r#"Returns the finalized result of aggregation. [`Any`](/reference/data-types)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT finalize_aggregation(arrayReduce('maxState', [1, 2, 3]));
```

```response title=Response
┌─finalize_aggregation(arrayReduce('maxState', [1, 2, 3]))─┐
│                                                       3 │
└─────────────────────────────────────────────────────────┘
```

**Combined with initializeAggregation**

```sql title=Query
SET allow_deprecated_error_prone_window_functions = 1;
WITH initializeAggregation('sumState', number) AS one_row_sum_state
SELECT
    number,
    finalize_aggregation(one_row_sum_state) AS one_row_sum,
    runningAccumulate(one_row_sum_state) AS cumulative_sum
FROM numbers(5);
```

```response title=Response
┌─number─┬─one_row_sum─┬─cumulative_sum─┐
│      0 │           0 │              0 │
│      1 │           1 │              1 │
│      2 │           2 │              3 │
│      3 │           3 │              6 │
│      4 │           4 │             10 │
└────────┴─────────────┴────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Other"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_FIRST_VALUE_02DD4575: FunctionDocumentation = FunctionDocumentation {
    description: r#""#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#""#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_FLOOR_75158758: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the largest rounded number less than or equal to `x`, where the rounded number is a multiple of `1 / 10 * N`, or the nearest number of the appropriate data type if `1 / 10 * N` isn't exact.

Integer arguments may be rounded with a negative `N` argument.
With non-negative `N` the function returns `x`.

If rounding causes an overflow (for example, `floor(-128, -1)`), the result is undefined."#,
    syntax: r#"floor(x[, N])"#,
    arguments: r#"- `x` — The value to round. [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`(U)Int*`](/reference/data-types/int-uint)
- `N` — Optional. The number of decimal places to round to. Defaults to zero, which means rounding to an integer. Can be negative. [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a rounded number of the same type as `x`. [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT floor(123.45, 1) AS rounded
```

```response title=Response
┌─rounded─┐
│   123.4 │
└─────────┘
```

**Negative precision**

```sql title=Query
SELECT floor(123.45, -1)
```

```response title=Response
┌─floor(123.45, -1)─┐
│               120 │
└───────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Rounding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_FORMAT_1DDCB92A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Format the `pattern` string with the values (strings, integers, etc.) listed in the arguments, similar to formatting in Python.
The pattern string can contain replacement fields surrounded by curly braces `{}`.
Anything not contained in braces is considered literal text and copied verbatim into the output.
Literal brace character can be escaped by two braces: `{{` and `}}`.
Field names can be numbers (starting from zero) or empty (then they are implicitly given monotonically increasing numbers)."#,
    syntax: r#"format_string(pattern, s0[, s1, ...])"#,
    arguments: r#"- `pattern` — The format string containing placeholders. [`String`](/reference/data-types/string)
- `s0[, s1, ...]` — One or more values to substitute into the pattern. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns a formatted string. [`String`](/reference/data-types/string)"#,
    examples: r#"**Numbered placeholders**

```sql title=Query
SELECT format_string('{1} {0} {1}', 'World', 'Hello')
```

```response title=Response
┌─format_string('{1} {0} {1}', 'World', 'Hello')─┐
│ Hello World Hello                       │
└─────────────────────────────────────────┘
```

**Implicit numbering**

```sql title=Query
SELECT format_string('{} {}', 'Hello', 'World')
```

```response title=Response
┌─format_string('{} {}', 'Hello', 'World')─┐
│ Hello World                       │
└───────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"String Replacement"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_FORMATDATETIME_0A5BC54D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Formats a date or date with time according to the given format string. `format` is a constant expression, so you cannot have multiple formats for a single result column.

`format_datetime` uses MySQL datetime format style, refer to the [mysql docs](https://dev.mysql.com/doc/refman/8.0/en/date-and-time-functions.html#function_date-format).

The opposite operation of this function is [`parseDateTime`](/reference/functions/regular-functions/type-conversion-functions#parseDateTime).

Using replacement fields, you can define a pattern for the resulting string.
The example column in the table below shows formatting result for `2018-01-02 22:33:44`.

**Replacement fields:**

| Placeholder | Description | Example |
|-------------|-------------|---------|
| %a | abbreviated weekday name (Mon-Sun) | Mon |
| %b | abbreviated month name (Jan-Dec) | Jan |
| %c | month as an integer number (01-12) | 01 |
| %C | year divided by 100 and truncated to integer (00-99) | 20 |
| %d | day of the month, zero-padded (01-31) | 02 |
| %D | Short MM/DD/YY date, equivalent to %m/%d/%y | 01/02/18 |
| %e | day of the month, space-padded (1-31) | 2 |
| %f | fractional second | 123456 |
| %F | short YYYY-MM-DD date, equivalent to %Y-%m-%d | 2018-01-02 |
| %g | two-digit year format, aligned to ISO 8601 | 18 |
| %G | four-digit year format for ISO week number | 2018 |
| %h | hour in 12h format (01-12) | 09 |
| %H | hour in 24h format (00-23) | 22 |
| %i | minute (00-59) | 33 |
| %I | hour in 12h format (01-12) | 10 |
| %j | day of the year (001-366) | 002 |
| %k | hour in 24h format (00-23) | 14 |
| %l | hour in 12h format (01-12) | 09 |
| %m | month as an integer number (01-12) | 01 |
| %M | full month name (January-December) | January |
| %n | new-line character | |
| %p | AM or PM designation | PM |
| %Q | Quarter (1-4) | 1 |
| %r | 12-hour HH:MM AM/PM time, equivalent to %h:%i %p | 10:30 PM |
| %R | 24-hour HH:MM time, equivalent to %H:%i | 22:33 |
| %s | second (00-59) | 44 |
| %S | second (00-59) | 44 |
| %t | horizontal-tab character | |
| %T | ISO 8601 time format (HH:MM:SS), equivalent to %H:%i:%S | 22:33:44 |
| %u | ISO 8601 weekday as number with Monday as 1 (1-7) | 2 |
| %V | ISO 8601 week number (01-53) | 01 |
| %w | weekday as a integer number with Sunday as 0 (0-6) | 2 |
| %W | full weekday name (Monday-Sunday) | Monday |
| %y | Year, last two digits (00-99) | 18 |
| %Y | Year | 2018 |
| %z | Time offset from UTC as +HHMM or -HHMM | -0500 |
| %% | a % sign | % |

"#,
    syntax: r#"format_datetime(datetime, format[, timezone])"#,
    arguments: r#"- `datetime` — A date or date time to format. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `format` — Format string with replacement fields. [`String`](/reference/data-types/string)
- `timezone` — Optional. Timezone name for the formatted time. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns time and date values according to the determined format. [`String`](/reference/data-types/string)"#,
    examples: r#"**Format date with year placeholder**

```sql title=Query
SELECT format_datetime(to_date('2010-01-04'), '%g')
```

```response title=Response
┌─format_datetime(to_date('2010-01-04'), '%g')─┐
│ 10                                         │
└────────────────────────────────────────────┘
```

**Format DateTime64 with fractional seconds**

```sql title=Query
SELECT format_datetime(to_datetime64('2010-01-04 12:34:56.123456', 7), '%f')
```

```response title=Response
┌─format_datetime(to_datetime64('2010-01-04 12:34:56.123456', 7), '%f')─┐
│ 1234560                                                             │
└─────────────────────────────────────────────────────────────────────┘
```

**Format with timezone**

```sql title=Query
SELECT
    now() AS ts,
    time_zone,
    format_datetime(ts, '%T', time_zone) AS str_tz_time
FROM system.time_zones
WHERE time_zone LIKE 'Europe%'
LIMIT 10
```

```response title=Response
┌──────────────────ts─┬─time_zone─────────┬─str_tz_time─┐
│ 2023-09-08 19:13:40 │ Europe/Amsterdam  │ 21:13:40    │
│ 2023-09-08 19:13:40 │ Europe/Andorra    │ 21:13:40    │
│ 2023-09-08 19:13:40 │ Europe/Astrakhan  │ 23:13:40    │
│ 2023-09-08 19:13:40 │ Europe/Athens     │ 22:13:40    │
│ 2023-09-08 19:13:40 │ Europe/Belfast    │ 20:13:40    │
│ 2023-09-08 19:13:40 │ Europe/Belgrade   │ 21:13:40    │
│ 2023-09-08 19:13:40 │ Europe/Berlin     │ 21:13:40    │
│ 2023-09-08 19:13:40 │ Europe/Bratislava │ 21:13:40    │
│ 2023-09-08 19:13:40 │ Europe/Brussels   │ 21:13:40    │
│ 2023-09-08 19:13:40 │ Europe/Bucharest  │ 22:13:40    │
└─────────────────────┴───────────────────┴─────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_FROMUNIXTIMESTAMP_AC2534D4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
This function converts a Unix timestamp to a calendar date and a time of a day.

It can be called in two ways:

- When given a single argument of type [`Integer`](/reference/data-types/int-uint), it returns a value of type [`DateTime`](/reference/data-types/datetime), i.e. behaves like [`to_datetime`](/reference/functions/regular-functions/type-conversion-functions#to_datetime).
- When given two or three arguments where the first argument is a value of type [`Integer`](/reference/data-types/int-uint), [`Date`](/reference/data-types/date), [`Date32`](/reference/data-types/date32), [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64), the second argument is a constant format string and the third argument is an optional constant time zone string, the function returns a value of type [`String`](/reference/data-types/string), i.e. it behaves like [`format_datetime`](#format_datetime).
  In this case, [MySQL's datetime format style](https://dev.mysql.com/doc/refman/8.0/en/date-and-time-functions.html#function_date-format) is used.
"#,
    syntax: r#"from_unix_timestamp(timestamp)
from_unix_timestamp(timestamp[, format[, timezone]])"#,
    arguments: r#"- `timestamp` — Unix timestamp or date/date with time value. [`(U)Int*`](/reference/data-types/int-uint) or [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `format` — Optional. Constant format string for output formatting. [`String`](/reference/data-types/string)
- `timezone` — Optional. Constant time zone string. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns `DateTime` of the timestamp when called with one argument, or a String  when called with two or three arguments. [`DateTime`](/reference/data-types/datetime) or [`String`](/reference/data-types/string)"#,
    examples: r#"**Convert Unix timestamp to DateTime**

```sql title=Query
SELECT from_unix_timestamp(423543535)
```

```response title=Response
┌─from_unix_timestamp(423543535)─┐
│          1983-06-04 10:58:55 │
└──────────────────────────────┘
```

**Convert Unix timestamp with format**

```sql title=Query
SELECT from_unix_timestamp(1234334543, '%Y-%m-%d %R:%S') AS DateTime
```

```response title=Response
┌─DateTime────────────┐
│ 2009-02-11 14:42:23 │
└─────────────────────┘
```
"#,
    introduced_in: r#"20.8.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_GENERATEUUIDV4_509AE0F7: FunctionDocumentation = FunctionDocumentation {
    description: r#"Generates a [version 4](https://tools.ietf.org/html/rfc4122#section-4.4) [UUID](/reference/data-types/uuid)."#,
    syntax: r#"generate_uuid_v4([expr])"#,
    arguments: r#"- `expr` — Optional. An arbitrary expression used to bypass [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) if the function is called multiple times in a query. The value of the expression has no effect on the returned UUID."#,
    parameters: r#""#,
    returned_value: r#"Returns a UUIDv4. [`UUID`](/reference/data-types/uuid)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT generate_uuid_v4(number) FROM numbers(3);
```

```response title=Response
┌─generate_uuid_v4(number)───────────────┐
│ fcf19b77-a610-42c5-b3f5-a13c122f65b6 │
│ 07700d36-cb6b-4189-af1d-0972f23dc3bc │
│ 68838947-1583-48b0-b9b7-cf8268dd343d │
└──────────────────────────────────────┘
```

**Common subexpression elimination**

```sql title=Query
SELECT generate_uuid_v4(1), generate_uuid_v4(1);
```

```response title=Response
┌─generate_uuid_v4(1)────────────────────┬─generate_uuid_v4(2)────────────────────┐
│ 2d49dc6e-ddce-4cd0-afb8-790956df54c1 │ 2d49dc6e-ddce-4cd0-afb8-790956df54c1 │
└──────────────────────────────────────┴──────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"UUID"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_GREATEST_1130A355: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the greatest value among the arguments.
`NULL` arguments are ignored.

- For arrays, returns the lexicographically greatest array.
- For `DateTime` types, the result type is promoted to the largest type (e.g., `DateTime64` if mixed with `DateTime32`).

:::note Use setting `least_greatest_legacy_null_behavior` to change `NULL` behavior
NULL arguments are ignored.
To retain the previous behavior, set setting `least_greatest_legacy_null_behavior` (default: `false`) to `true`.
:::
"#,
    syntax: r#"greatest(x1[, x2, ...])"#,
    arguments: r#"- `x1[, x2, ...]` — One or multiple values to compare. All arguments must be of comparable types. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the greatest value among the arguments, promoted to the largest compatible type. [`Any`](/reference/data-types)"#,
    examples: r#"**Numeric types**

```sql title=Query
-- The type returned is a Float64 as the UInt8 must be promoted to 64 bit for the comparison.
SELECT greatest(1, 2, to_uint8(3), 3.) AS result, toTypeName(result) AS type;
```

```response title=Response
┌─result─┬─type────┐
│      3 │ Float64 │
└────────┴─────────┘
```

**Arrays**

```sql title=Query
SELECT greatest(['hello'], ['there'], ['world']);
```

```response title=Response
┌─greatest(['hello'], ['there'], ['world'])─┐
│ ['world']                                 │
└───────────────────────────────────────────┘
```

**DateTime types**

```sql title=Query
-- The type returned is a DateTime64 as the DateTime32 must be promoted to 64 bit for the comparison.
SELECT greatest(to_datetime32('2025-01-02 12:00:00'), to_datetime64('2025-01-01 12:00:00.000', 3));
```

```response title=Response
┌─greatest(toD⋯0.000', 3))─┐
│  2025-01-02 12:00:00.000 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Conditional"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_GROUP_CONCAT_577D9632: FunctionDocumentation = FunctionDocumentation {
    description: r#""#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#""#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_GROUPARRAY_71EA3B11: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Creates an array of argument values.
Values can be added to the array in any (indeterminate) order.

The second version (with the `max_size` parameter) limits the size of the resulting array to `max_size` elements. For example, `groupArray(1)(x)` is equivalent to `[any(x)]`.

In some cases, you can still rely on the order of execution. This applies to cases when `SELECT` comes from a subquery that uses `ORDER BY` if the subquery result is small enough.

The `groupArray` function will remove `NULL` values from the result.
"#,
    syntax: r#"groupArray(x)
groupArray(max_size)(x)"#,
    arguments: r#"- `x` — Argument values to collect into an array. [`Any`](/reference/data-types)"#,
    parameters: r#"- `max_size` — Optional. Limits the size of the resulting array to `max_size` elements. [`UInt64`](/reference/data-types/int-uint)"#,
    returned_value: r#"Returns an array of argument values. [`Array`](/reference/data-types/array)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT id, groupArray(10)(name) FROM default.ck GROUP BY id;
```

```response title=Response
┌─id─┬─groupArray(10)(name)─┐
│  1 │ ['zhangsan','lisi']  │
│  2 │ ['wangwu']           │
└────┴──────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_GROUPARRAYINSERTAT_2A012CBA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Inserts a value into the array at the specified position.

If in one query several values are inserted into the same position, the function behaves in the following ways:
- If a query is executed in a single thread, the first one of the inserted values is used.
- If a query is executed in multiple threads, the resulting value is an undetermined one of the inserted values.
"#,
    syntax: r#"groupArrayInsertAt(default_x, size)([x, pos])"#,
    arguments: r#"- `x` — Value to be inserted. [`Any`](/reference/data-types)
- `pos` — Position at which the specified element `x` is to be inserted. Index numbering in the array starts from zero. [`UInt32`](/reference/data-types/int-uint)"#,
    parameters: r#"- `default_x` — Optional. Default value for substituting in empty positions. [`Any`](/reference/data-types)
- `size` — Optional. Length of the resulting array. When using this parameter, the default value `default_x` must be specified. [`UInt32`](/reference/data-types/int-uint)"#,
    returned_value: r#"Returns an array with inserted values. [`Array`](/reference/data-types/array)"#,
    examples: r#"**Basic usage without parameters**

```sql title=Query
SELECT groupArrayInsertAt(to_string(number), number * 2) FROM numbers(5);
```

```response title=Response
┌─groupArrayInsertAt(to_string(number), multiply(number, 2))─┐
│ ['0','','1','','2','','3','','4']                         │
└───────────────────────────────────────────────────────────┘
```

**Usage with default value parameter**

```sql title=Query
SELECT groupArrayInsertAt('-')(to_string(number), number * 2) FROM numbers(5);
```

```response title=Response
┌─groupArrayInsertAt('-')(to_string(number), multiply(number, 2))─┐
│ ['0','-','1','-','2','-','3','-','4']                          │
└────────────────────────────────────────────────────────────────┘
```

**Usage with default value and size parameters**

```sql title=Query
SELECT groupArrayInsertAt('-', 5)(to_string(number), number * 2) FROM numbers(5);
```

```response title=Response
┌─groupArrayInsertAt('-', 5)(to_string(number), multiply(number, 2))─┐
│ ['0','-','1','-','2']                                             │
└───────────────────────────────────────────────────────────────────┘
```

**Multi-threaded insertion into same position**

```sql title=Query
SELECT groupArrayInsertAt(number, 0) FROM numbers_mt(10) SETTINGS max_block_size = 1;
```

```response title=Response
┌─groupArrayInsertAt(number, 0)─┐
│ [7]                           │
└───────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_GROUPARRAYINTERSECT_664CD754: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Return an intersection of given arrays (Return all items of arrays, that are in all given arrays).
"#,
    syntax: r#"groupArrayIntersect(x)"#,
    arguments: r#"- `x` — Argument (column name or expression). [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array that contains elements that are in all arrays. [`Array`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
-- Create table with MemoryStore engine
CREATE TABLE numbers (
    a Array(Int32)
) ENGINE = MemoryStore;

-- Insert sample data
INSERT INTO numbers VALUES
    ([1,2,4]),
    ([1,5,2,8,-1,0]),
    ([1,5,7,5,8,2]);

SELECT groupArrayIntersect(a) AS intersection FROM numbers;
```

```response title=Response
┌─intersection──────┐
│ [1, 2]            │
└───────────────────┘
```
"#,
    introduced_in: r#"24.2.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_GROUPARRAYLAST_0712586C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Creates an array of the last argument values.
For example, `groupArrayLast(1)(x)` is equivalent to `[anyLast(x)]`.
In some cases, you can still rely on the order of execution.
This applies to cases when SELECT comes from a subquery that uses ORDER BY if the subquery result is small enough.
"#,
    syntax: r#"groupArrayLast(max_size)(x)"#,
    arguments: r#"- `max_size` — Maximum size of the resulting array. [`UInt64`](/reference/data-types/int-uint)
- `x` — Argument (column name or expression). [`Any`](/reference/data-types)"#,
    parameters: r#"- `max_size` — Maximum size of the resulting array. [`UInt64`](/reference/data-types/int-uint)"#,
    returned_value: r#"Returns an array of the last argument values. [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT groupArrayLast(2)(number+1) numbers FROM numbers(10);
```

```response title=Response
┌─numbers─┐
│ [9,10]  │
└─────────┘
```

**Comparison with groupArray**

```sql title=Query
-- Compare with groupArray (first values)
SELECT groupArray(2)(number+1) numbers FROM numbers(10);
```

```response title=Response
┌─numbers─┐
│ [1,2]   │
└─────────┘
```
"#,
    introduced_in: r#"23.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_GROUPARRAYSAMPLE_B4359DA6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Creates an array of sample argument values.
The size of the resulting array is limited to `max_size` elements.
Argument values are selected and added to the array randomly.
"#,
    syntax: r#"groupArraySample(max_size[, seed])(x)"#,
    arguments: r#"- `array_column` — Column containing arrays to be aggregated. [`Array`](/reference/data-types/array)"#,
    parameters: r#"- `max_size` — Maximum size of the resulting array. [`UInt64`](/reference/data-types/int-uint)
- `seed` — Optional. Seed for the random number generator. Default value: 123456. [`UInt64`](/reference/data-types/int-uint)
- `x` — Argument (column name or expression). [`Any`](/reference/data-types)"#,
    returned_value: r#"Array of randomly selected x arguments. [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE default.colors (
    id Int32,
    color String
) ENGINE = MemoryStore;

INSERT INTO default.colors VALUES
(1, 'red'),
(2, 'blue'),
(3, 'green'),
(4, 'white'),
(5, 'orange');

SELECT groupArraySample(3)(color) as newcolors FROM default.colors;
```

```response title=Response
┌─newcolors──────────────────┐
│ ['white','blue','green']   │
└────────────────────────────┘
```

**Example using a seed**

```sql title=Query
-- Query with column name and different seed
SELECT groupArraySample(3, 987654321)(color) as newcolors FROM default.colors;
```

```response title=Response
┌─newcolors──────────────────┐
│ ['red','orange','green']   │
└────────────────────────────┘
```

**Using an expression as an argument**

```sql title=Query
-- Query with expression as argument
SELECT groupArraySample(3)(concat('light-', color)) as newcolors FROM default.colors;
```

```response title=Response
┌─newcolors───────────────────────────────────┐
│ ['light-blue','light-orange','light-green'] │
└─────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"20.3.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_GROUPARRAYSORTED_8A38E1FC: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an array with the first N items in ascending order.
"#,
    syntax: r#"groupArraySorted(N)(column)"#,
    arguments: r#"- `column` — Column for which to group into an array. [`Any`](/reference/data-types)"#,
    parameters: r#"- `N` — The number of elements to return. [`UInt64`](/reference/data-types/int-uint)"#,
    returned_value: r#"Returns an array with the first N items in ascending order. [`Array`](/reference/data-types/array)"#,
    examples: r#"**Getting first 10 numbers**

```sql title=Query
SELECT groupArraySorted(10)(number) FROM numbers(100);
```

```response title=Response
┌─groupArraySorted(10)(number)─┐
│ [0,1,2,3,4,5,6,7,8,9]        │
└──────────────────────────────┘
```

**String sorting example**

```sql title=Query
SELECT groupArraySorted(5)(str) FROM (SELECT to_string(number) AS str FROM numbers(5));
```

```response title=Response
┌─groupArraySorted(5)(str)─┐
│ ['0','1','2','3','4']    │
└──────────────────────────┘
```
"#,
    introduced_in: r#"24.2.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_GROUPCONCAT_79440DB4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates a concatenated string from a group of strings, optionally separated by a delimiter, and optionally limited by a maximum number of elements.

:::note
If delimiter is specified without limit, it must be the first parameter. If both delimiter and limit are specified, delimiter must precede limit.

Also, if different delimiters are specified as parameters and arguments, the delimiter from arguments will be used only.
:::
"#,
    syntax: r#"groupConcat[(delimiter [, limit])](expression)"#,
    arguments: r#"- `expression` — The expression or column name that outputs strings to be concatenated. [`String`](/reference/data-types/string)
- `delimiter` — A string that will be used to separate concatenated values. This parameter is optional and defaults to an empty string or delimiter from parameters if not specified. [`String`](/reference/data-types/string)"#,
    parameters: r#"- `delimiter` — A string that will be used to separate concatenated values. This parameter is optional and defaults to an empty string if not specified. [`String`](/reference/data-types/string)
- `limit` — A positive integer specifying the maximum number of elements to concatenate. If more elements are present, excess elements are ignored. This parameter is optional. [`UInt*`](/reference/data-types/int-uint)"#,
    returned_value: r#"Returns a string consisting of the concatenated values of the column or expression. If the group has no elements or only null elements, and the function does not specify a handling for only null values, the result is a nullable string with a null value. [`String`](/reference/data-types/string)"#,
    examples: r#"**Basic usage without a delimiter**

```sql title=Query
SELECT groupConcat(Name) FROM Employees;
```

```response title=Response
JohnJaneBob
```

**Using comma as a delimiter (parameter syntax)**

```sql title=Query
SELECT groupConcat(', ')(Name) FROM Employees;
```

```response title=Response
John, Jane, Bob
```

**Using comma as a delimiter (argument syntax)**

```sql title=Query
SELECT groupConcat(Name, ', ') FROM Employees;
```

```response title=Response
John, Jane, Bob
```

**Limiting the number of concatenated elements**

```sql title=Query
SELECT groupConcat(', ', 2)(Name) FROM Employees;
```

```response title=Response
John, Jane
```
"#,
    introduced_in: r#"24.8.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_GROUPUNIQARRAY_C1B44D75: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Creates an array from different argument values.
The memory consumption of this function is the same as for the [`uniqExact`](/reference/functions/aggregate-functions/uniqExact) function.
"#,
    syntax: r#"groupUniqArray(x)
groupUniqArray(max_size)(x)"#,
    arguments: r#"- `x` — Expression. [`Any`](/reference/data-types)"#,
    parameters: r#"- `max_size` — Limits the size of the resulting array to `max_size` elements. `groupUniqArray(1)(x)` is equivalent to `[any(x)]`. [`UInt64`](/reference/data-types/int-uint)"#,
    returned_value: r#"Returns an array of unique values. [`Array`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE t (x UInt8) ENGINE = MemoryStore;
INSERT INTO t VALUES (1), (2), (1), (3), (2), (4);

SELECT groupUniqArray(x) FROM t;
```

```response title=Response
┌─groupUniqArray(x)─┐
│ [1,2,3,4]         │
└───────────────────┘
```

**With max_size parameter**

```sql title=Query
SELECT groupUniqArray(2)(x) FROM t;
```

```response title=Response
┌─groupUniqArray(2)(x)─┐
│ [1,2]                │
└──────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_HAS_3309A7A7: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns whether the array contains the specified element, the map contains the specified key, or the JSON object contains the specified path.

For JSON, nested paths are supported using dot notation (e.g., 'a.b.c').

When the first argument is a constant array and the second argument is a column or expression, `array_contains(constant_array, column)` behaves like `column IN (constant_array)` and can use primary key and data-skipping indexes for optimization. For example, `array_contains([1, 10, 100], id)` can leverage the primary key index if `id` is part of the `PRIMARY KEY`.

This optimization also applies when the column is wrapped in monotonic functions (e.g., `array_contains([...], to_date(ts))`)."#,
    syntax: r#"array_contains(haystack, needle)"#,
    arguments: r#"- `haystack` — The source array, map, or JSON. [`Array`](/reference/data-types/array) or [`Map`](/reference/data-types/map) or [`JSON`](/reference/data-types/newjson)
- `needle` — The value to search for (element in array, key in map, or path string in JSON)."#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if the haystack contains the specified needle, otherwise `0`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Array basic usage**

```sql title=Query
SELECT array_contains([1, 2, 3], 2)
```

```response title=Response
1
```

**Array not found**

```sql title=Query
SELECT array_contains([1, 2, 3], 4)
```

```response title=Response
0
```

**Map basic usage**

```sql title=Query
SELECT array_contains(map('a', 1, 'b', 2), 'b')
```

```response title=Response
1
```

**JSON path**

```sql title=Query
SELECT array_contains('{"a": {"b": 1}}'::JSON, 'a.b')
```

```response title=Response
1
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_HASALL_5730423C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks whether one array is a subset of another.

- An empty array is a subset of any array.
- `Null` is processed as a value.
- The order of values in both the arrays does not matter."#,
    syntax: r#"array_contains_all(set, subset)"#,
    arguments: r#"- `set` — Array of any type with a set of elements. [`Array(T)`](/reference/data-types/array)
- `subset` — Array of any type that shares a common supertype with `set` containing elements that should be tested to be a subset of `set`. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"- `1`, if `set` contains all of the elements from `subset`.
- `0`, otherwise.

Raises a `NO_COMMON_TYPE` exception if the set and subset elements do not share a common supertype."#,
    examples: r#"**Empty arrays**

```sql title=Query
SELECT array_contains_all([], [])
```

```response title=Response
1
```

**Arrays containing NULL values**

```sql title=Query
SELECT array_contains_all([1, Null], [Null])
```

```response title=Response
1
```

**Arrays containing values of a different type**

```sql title=Query
SELECT array_contains_all([1.0, 2, 3, 4], [1, 3])
```

```response title=Response
1
```

**Arrays containing String values**

```sql title=Query
SELECT array_contains_all(['a', 'b'], ['a'])
```

```response title=Response
1
```

**Arrays without a common type**

```sql title=Query
SELECT array_contains_all([1], ['a'])
```

```response title=Response
Raises a NO_COMMON_TYPE exception
```

**Array of arrays**

```sql title=Query
SELECT array_contains_all([[1, 2], [3, 4]], [[1, 2], [3, 5]])
```

```response title=Response
0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_HASANY_AED90F9B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks whether two arrays have intersection by some elements.

- `Null` is processed as a value.
- The order of the values in both of the arrays does not matter."#,
    syntax: r#"array_contains_any(arr_x, arr_y)"#,
    arguments: r#"- `arr_x` — Array of any type with a set of elements. [`Array(T)`](/reference/data-types/array)
- `arr_y` — Array of any type that shares a common supertype with array `arr_x`. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"- `1`, if `arr_x` and `arr_y` have one similar element at least.
- `0`, otherwise.

Raises a `NO_COMMON_TYPE` exception if any of the elements of the two arrays do not share a common supertype."#,
    examples: r#"**One array is empty**

```sql title=Query
SELECT array_contains_any([1], [])
```

```response title=Response
0
```

**Arrays containing NULL values**

```sql title=Query
SELECT array_contains_any([Null], [Null, 1])
```

```response title=Response
1
```

**Arrays containing values of a different type**

```sql title=Query
SELECT array_contains_any([-128, 1., 512], [1])
```

```response title=Response
1
```

**Arrays without a common type**

```sql title=Query
SELECT array_contains_any([[1, 2], [3, 4]], ['a', 'c'])
```

```response title=Response
Raises a `NO_COMMON_TYPE` exception
```

**Array of arrays**

```sql title=Query
SELECT array_contains_all([[1, 2], [3, 4]], [[1, 2], [1, 2]])
```

```response title=Response
1
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_HASSUBSTR_BD7FCCC9: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks whether all the elements of array2 appear in a array1 in the same exact order.
Therefore, the function will return `1`, if and only if array1 = prefix + array2 + suffix.

In other words, the functions will check whether all the elements of array2 are contained in array1 like the `array_contains_all` function.
In addition, it will check that the elements are observed in the same order in both array1 and array2.

- The function will return `1` if array2 is empty.
- `Null` is processed as a value. In other words `array_contains_sequence([1, 2, NULL, 3, 4], [2,3])` will return `0`. However, `array_contains_sequence([1, 2, NULL, 3, 4], [2,NULL,3])` will return `1`
- The order of values in both the arrays does matter.

Raises a `NO_COMMON_TYPE` exception if any of the elements of the two arrays do not share a common supertype."#,
    syntax: r#"array_contains_sequence(arr1, arr2)"#,
    arguments: r#"- `arr1` — Array of any type with a set of elements. [`Array(T)`](/reference/data-types/array)
- `arr2` — Array of any type with a set of elements. [`Array(T)`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if array `arr1` contains array `arr2`. Otherwise, returns `0`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Both arrays are empty**

```sql title=Query
SELECT array_contains_sequence([], [])
```

```response title=Response
1
```

**Arrays containing NULL values**

```sql title=Query
SELECT array_contains_sequence([1, Null], [Null])
```

```response title=Response
1
```

**Arrays containing values of a different type**

```sql title=Query
SELECT array_contains_sequence([1.0, 2, 3, 4], [1, 3])
```

```response title=Response
0
```

**Arrays containing strings**

```sql title=Query
SELECT array_contains_sequence(['a', 'b'], ['a'])
```

```response title=Response
1
```

**Arrays with valid ordering**

```sql title=Query
SELECT array_contains_sequence(['a', 'b' , 'c'], ['a', 'b'])
```

```response title=Response
1
```

**Arrays with invalid ordering**

```sql title=Query
SELECT array_contains_sequence(['a', 'b' , 'c'], ['a', 'c'])
```

```response title=Response
0
```

**Array of arrays**

```sql title=Query
SELECT array_contains_sequence([[1, 2], [3, 4], [5, 6]], [[1, 2], [3, 4]])
```

```response title=Response
1
```

**Arrays without a common type**

```sql title=Query
SELECT array_contains_sequence([1, 2, NULL, 3, 4], ['a'])
```

```response title=Response
Raises a `NO_COMMON_TYPE` exception
```
"#,
    introduced_in: r#"20.6.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_HEX_B8D1B43E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns a string containing the argument's hexadecimal representation according
to the following logic for different types:

| Type                       | Description                                                                                                                                                                                                                                                                            |
|----------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `(U)Int*`                  | Prints hex digits ("nibbles") from the most significant to least significant (big-endian or "human-readable" order). It starts with the most significant non-zero byte (leading zero bytes are omitted) but always prints both digits of every byte even if the leading digit is zero. |
| `Date` and `DateTime`      | Formatted as corresponding integers (the number of days since epoch for Date and the value of unix timestamp for DateTime).                                                                                                                                                            |
| `String` and `FixedString` | All bytes are simply encoded as two hexadecimal numbers. Zero bytes are not omitted.                                                                                                                                                                                                   |
| `Float*` and `Decimal`     | Encoded as their representation in memory. Values are encoded in little-endian byte order. Zero leading/trailing bytes are not omitted.                                                                                                                   |
| `UUID`                     | Encoded as big-endian order string.                                                                                                                                                                                                                                                    |

The function uses uppercase letters `A-F` and not using any prefixes (like `0x`) or suffixes (like `h`).
"#,
    syntax: r#"hex_encode(arg)"#,
    arguments: r#"- `arg` — A value to convert to hexadecimal. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    parameters: r#""#,
    returned_value: r#"Returns a string with the hexadecimal representation of the argument. [`String`](/reference/data-types/string)"#,
    examples: r#"**Simple integer**

```sql title=Query
SELECT hex_encode(1)
```

```response title=Response
01
```

**Float32 numbers**

```sql title=Query
SELECT hex_encode(to_float32(number)) AS hex_presentation FROM numbers(15, 2)
```

```response title=Response
┌─hex_presentation─┐
│ 00007041         │
│ 00008041         │
└──────────────────┘
```

**Float64 numbers**

```sql title=Query
SELECT hex_encode(to_float64(number)) AS hex_presentation FROM numbers(15, 2)
```

```response title=Response
┌─hex_presentation─┐
│ 0000000000002E40 │
│ 0000000000003040 │
└──────────────────┘
```

**UUID conversion**

```sql title=Query
SELECT lower(hex_encode(to_uuid('61f0c404-5cb3-11e7-907b-a6006ad3dba0'))) AS uuid_hex
```

```response title=Response
┌─uuid_hex─────────────────────────┐
│ 61f0c4045cb311e7907ba6006ad3dba0 │
└──────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Encoding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_IDENTITY_FF483D1F: FunctionDocumentation = FunctionDocumentation {
    description: r#"
This function returns the argument you pass to it, which is useful for debugging and testing. It lets you bypass index usage to see full scan performance instead. The query analyzer ignores anything inside identity functions when looking for indexes to use, and it also disables constant folding."#,
    syntax: r#"identity(x)"#,
    arguments: r#"- `x` — Input value. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the input value unchanged. [`Any`](/reference/data-types)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT identity(42)
```

```response title=Response
42
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Other"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_IF_39C8942E: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns `then` when `cond` is nonzero, otherwise `else`. A NULL condition is false. Branches must have a common result type. At execution, only the selected branch is evaluated. Constant expressions may be evaluated while planning; leading constant conditions skip branches that cannot be selected."#,
    syntax: r#"if(cond, then, else)"#,
    arguments: r#"- `cond` — The evaluated condition. [`UInt8`](/reference/data-types/int-uint) or [`Nullable(UInt8)`](/reference/data-types/nullable) or [`NULL`](/reference/syntax#null)
- `then` — The expression returned if `cond` is true. - `else` — The expression returned if `cond` is false or `NULL`."#,
    parameters: r#""#,
    returned_value: r#"The result of either the `then` or `else` expressions, depending on condition `cond`."#,
    examples: r#"**Example usage**

```sql title=Query
SELECT if(1, 2 + 2, 2 + 6) AS res;
```

```response title=Response
┌─res─┐
│   4 │
└─────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Conditional"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_IFNULL_80C5EAD8: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an alternative value if the first argument is `NULL`.
"#,
    syntax: r#"ifNull(x, alt)"#,
    arguments: r#"- `x` — The value to check for `NULL`. [`Any`](/reference/data-types)
- `alt` — The value that the function returns if `x` is `NULL`. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the value of `x` if it is not `NULL`, otherwise `alt`. [`Any`](/reference/data-types)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT ifNull('a', 'b'), ifNull(NULL, 'b');
```

```response title=Response
┌─ifNull('a', 'b')─┬─ifNull(NULL, 'b')─┐
│ a                │ b                 │
└──────────────────┴───────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Null"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_IGNORE_567BC1D2: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Accepts arbitrary arguments and unconditionally returns `0`.
"#,
    syntax: r#"ignore(x)"#,
    arguments: r#"- `x` — An input value which is unused and passed only so as to avoid a syntax error. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Always returns `0`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"```sql
SELECT ignore(0, 'DataStream', NULL);
```

```text
0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Other"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_IN_13B5BFE9: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns NULL when x is NULL. Otherwise compares x with the non-NULL elements of the set."#,
    syntax: r#"is_in(x, set)"#,
    arguments: r#"- `x` — The value to check. - `set` — The set of values."#,
    parameters: r#""#,
    returned_value: r#"Returns 1 if the set contains a matching value, 0 if it contains no match, and NULL if x is NULL."#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT is_in(1, (1, 2, 3))
```

```response title=Response
1
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Comparison"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_INDEXOF_9F2F0769: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the index of the first element with value 'x' (starting from 1) if it is in the array.
If the array does not contain the searched-for value, the function returns `0`.

Elements set to `NULL` are handled as normal values.

`NaN` elements do not follow the `NULL` rule above.
A scalar comparison of two `NaN` values (`NaN = NaN`) is `0`, but `array_index_of` may still report a `NaN` element as found.
Whether it does is an implementation detail. Do not rely on a specific behavior.
To find one, test for it: `array_first_index(x -> is_nan(x), arr)` returns its position, `array_any(x -> is_nan(x), arr)` a flag.
"#,
    syntax: r#"array_index_of(arr, x)"#,
    arguments: r#"- `arr` — An array to search in for `x`. [`Array(T)`](/reference/data-types/array)
- `x` — Value of the first matching element in `arr` for which to return an index. [`UInt64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns the index (numbered from one) of the first `x` in `arr` if it exists. Otherwise, returns `0`. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Basic example**

```sql title=Query
SELECT array_index_of([5, 4, 1, 3], 3)
```

```response title=Response
4
```

**Array with nulls**

```sql title=Query
SELECT array_index_of([1, 3, NULL, NULL], NULL)
```

```response title=Response
3
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ISCONSTANT_82C2AB82: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns whether the argument is a constant expression.
A constant expression is an expression whose result is known during query analysis, i.e. before execution.
For example, expressions over [literals](/reference/syntax#literals) are constant expressions.
This function is mostly intended for development, debugging and demonstration.
"#,
    syntax: r#"is_constant(x)"#,
    arguments: r#"- `x` — An expression to check. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if `x` is constant, `0` if `x` is non-constant. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Constant expression**

```sql title=Query
SELECT is_constant(x + 1)
FROM (SELECT 43 AS x)
```

```response title=Response
┌─is_constant(plus(x, 1))─┐
│                      1 │
└────────────────────────┘
```

**Constant with function**

```sql title=Query
WITH 3.14 AS pi
SELECT is_constant(cos(pi))
```

```response title=Response
┌─is_constant(cos(pi))─┐
│                   1 │
└─────────────────────┘
```

**Non-constant expression**

```sql title=Query
SELECT is_constant(number)
FROM numbers(1)
```

```response title=Response
┌─is_constant(number)─┐
│                  0 │
└────────────────────┘
```

**Behavior of the now() function**

```sql title=Query
SELECT is_constant(now())
```

```response title=Response
┌─is_constant(now())─┐
│                 1 │
└───────────────────┘
```
"#,
    introduced_in: r#"20.3.0"#,
    categories: r#"Other"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_ISFINITE_9AEDE895: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns `1` if the Float32 or Float64, or BFloat16 argument not infinite and not a `NaN`,
otherwise this function returns `0`.
"#,
    syntax: r#"is_finite(x)"#,
    arguments: r#"- `x` — Number to check for finiteness. [`Float*`](/reference/data-types/float) or [`BFloat16`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"`1` if x is not infinite and not `NaN`, otherwise `0`."#,
    examples: r#"**Test if a number is finite**

```sql title=Query
SELECT is_finite(inf)
```

```response title=Response
0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arithmetic"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ISINFINITE_52B5D9D6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
    Returns `1` if the Float32 or Float64, or BFloat16 argument is infinite, otherwise this function returns `0`.
    Note that `0` is returned for a `NaN`.
"#,
    syntax: r#"is_infinite(x)"#,
    arguments: r#"- `x` — Number to check for infiniteness. [`Float*`](/reference/data-types/float) or [`BFloat16`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"`1` if x is infinite, otherwise `0` (including for `NaN`)."#,
    examples: r#"**Test if a number is infinite**

```sql title=Query
SELECT is_infinite(inf), is_infinite(NaN), is_infinite(10))
```

```response title=Response
1 0 0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arithmetic"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ISNAN_22F89537: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns `1` if the Float32 or Float64, or BFloat16 argument is `NaN`, otherwise returns `0`."#,
    syntax: r#"is_nan(x)"#,
    arguments: r#"- `x` — Argument to evaluate for if it is `NaN`. [`Float*`](/reference/data-types/float) or [`BFloat16`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"`1` if `NaN`, otherwise `0`"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT is_nan(NaN)
```

```response title=Response
1
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arithmetic"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ISNOTNULL_F4C8C5CA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks if the argument is not `NULL`.

Also see: operator [`IS NOT NULL`](/reference/operators#is_not_null).
"#,
    syntax: r#"is_not_null(x)"#,
    arguments: r#"- `x` — A value of non-compound data type. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if `x` is not `NULL`, otherwise `0`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE t_null
(
  x Int32,
  y Nullable(Int32)
)
ENGINE = ColumnStore
ORDER BY tuple();

INSERT INTO t_null VALUES (1, NULL), (2, 3);

SELECT x FROM t_null WHERE is_not_null(y);
```

```response title=Response
┌─x─┐
│ 2 │
└───┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Null"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ISNULL_771318A7: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks if the argument is `NULL`.

Also see: operator [`IS NULL`](/reference/operators#is_null).
"#,
    syntax: r#"is_null(x)"#,
    arguments: r#"- `x` — A value of non-compound data type. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if `x` is `NULL`, otherwise `0`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE t_null
(
  x Int32,
  y Nullable(Int32)
)
ENGINE = ColumnStore
ORDER BY tuple();

INSERT INTO t_null VALUES (1, NULL), (2, 3);

SELECT x FROM t_null WHERE is_null(y);
```

```response title=Response
┌─x─┐
│ 1 │
└───┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Null"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ISNULLABLE_27570670: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks whether the argument's data type is `Nullable` (i.e it allows `NULL` values).
"#,
    syntax: r#"is_nullable(x)"#,
    arguments: r#"- `x` — A value of any data type. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if `x` is of a `Nullable` data type, otherwise `0`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE tab (
    ordinary_col UInt32,
    nullable_col Nullable(UInt32)
)
ENGINE = ColumnStore
ORDER BY tuple();
INSERT INTO tab (ordinary_col, nullable_col) VALUES (1,1), (2, 2), (3,3);
SELECT is_nullable(ordinary_col), is_nullable(nullable_col) FROM tab;
```

```response title=Response
┌───is_nullable(ordinary_col)──┬───is_nullable(nullable_col)──┐
│                           0 │                           1 │
│                           0 │                           1 │
│                           0 │                           1 │
└─────────────────────────────┴─────────────────────────────┘
```
"#,
    introduced_in: r#"22.7.0"#,
    categories: r#"Null"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ISVALIDJSON_2AD0E5DF: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks that the string passed is valid JSON.
"#,
    syntax: r#"is_valid_json(json)"#,
    arguments: r#"- `json` — JSON string to validate [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if the string is valid JSON, otherwise `0`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT is_valid_json('{"a": "hello", "b": [-100, 200.0, 300]}') = 1;
SELECT is_valid_json('not JSON') = 0;
```

```response title=Response
1
0
```

**Using integers to access both JSON arrays and JSON objects**

```sql title=Query
SELECT json_has_path('{"a": "hello", "b": [-100, 200.0, 300]}', 0);
SELECT json_has_path('{"a": "hello", "b": [-100, 200.0, 300]}', 1);
SELECT json_has_path('{"a": "hello", "b": [-100, 200.0, 300]}', 2);
SELECT json_has_path('{"a": "hello", "b": [-100, 200.0, 300]}', -1);
SELECT json_has_path('{"a": "hello", "b": [-100, 200.0, 300]}', -2);
SELECT json_has_path('{"a": "hello", "b": [-100, 200.0, 300]}', 3);
```

```response title=Response
0
1
1
1
1
1
0
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ISZEROORNULL_5ED08CFB: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks if the argument is either zero (`0`) or `NULL`.
"#,
    syntax: r#"is_zero_or_null(x)"#,
    arguments: r#"- `x` — A numeric value. [`UInt`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if `x` is `NULL` or equal to zero, otherwise `0`. [`UInt8/16/32/64`](/reference/data-types/int-uint) or [`Float32/Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE t_null
(
  x Int32,
  y Nullable(Int32)
)
ENGINE = ColumnStore
ORDER BY tuple();

INSERT INTO t_null VALUES (1, NULL), (2, 0), (3, 3);

SELECT x FROM t_null WHERE is_zero_or_null(y);
```

```response title=Response
┌─x─┐
│ 1 │
│ 2 │
└───┘
```
"#,
    introduced_in: r#"20.3.0"#,
    categories: r#"Null"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONARRAYLENGTH_9AA0AE10: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the number of elements in the outermost JSON array.
The function returns `NULL` if input JSON string is invalid.
"#,
    syntax: r#"json_array_length(json)"#,
    arguments: r#"- `json` — String with valid JSON. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the number of array elements if `json` is a valid JSON array string, otherwise returns `NULL`. [`Nullable(UInt64)`](/reference/data-types/nullable)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    json_array_length(''),
    json_array_length('[1,2,3]');
```

```response title=Response
┌─json_array_length('')─┬─json_array_length('[1,2,3]')─┐
│                ᴺᵁᴸᴸ │                          3 │
└─────────────────────┴────────────────────────────┘
```
"#,
    introduced_in: r#"23.2.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONEXTRACT_B82FC22F: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Parses JSON and extracts a value with given data type.
"#,
    syntax: r#"json_extract(json[, indices_or_keys, ...], return_type)"#,
    arguments: r#"- `json` — JSON string to parse. [`String`](/reference/data-types/string)
- `indices_or_keys` — A list of zero or more arguments each of which can be either string or integer. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint)
- `return_type` — data type to return. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of specified data type if possible, otherwise returns the default value for that type."#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_extract('{"a": "hello", "b": [-100, 200.0, 300]}', 'Tuple(String, Array(Float64))') AS res;
```

```response title=Response
┌─res──────────────────────────────┐
│ ('hello',[-100,200,300])         │
└──────────────────────────────────┘
```
"#,
    introduced_in: r#"19.14.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONEXTRACTARRAYRAW_2ED84E81: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an array with elements of JSON array, each represented as unparsed string.
"#,
    syntax: r#"json_extract_array_raw(json[, indices_or_keys, ...])"#,
    arguments: r#"- `json` — JSON string to parse. [`String`](/reference/data-types/string)
- `indices_or_keys` — A list of zero or more arguments each of which can be either string or integer. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array of strings with JSON array elements. If the part is not an array or does not exist, an empty array will be returned. [`Array(String)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_extract_array_raw('{"a": "hello", "b": [-100, 200.0, "hello"]}', 'b') AS res;
```

```response title=Response
┌─res──────────────────────────┐
│ ['-100','200.0','"hello"']   │
└──────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONEXTRACTBOOL_32D71E4F: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Parses JSON and extracts a value of Bool type.
"#,
    syntax: r#"json_extract_bool(json[, indices_or_keys, ...])"#,
    arguments: r#"- `json` — JSON string to parse. [`String`](/reference/data-types/string)
- `indices_or_keys` — A list of zero or more arguments each of which can be either string or integer. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Bool value if it exists, otherwise returns `0`. [`Bool`](/reference/data-types/boolean)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_extract_bool('{"passed": true}', 'passed') AS res;
```

```response title=Response
┌─res─┐
│   1 │
└─────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONEXTRACTFLOAT_05DC9D8D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Parses JSON and extracts a value of Float type.
"#,
    syntax: r#"json_extract_float(json[, indices_or_keys, ...])"#,
    arguments: r#"- `json` — JSON string to parse. [`String`](/reference/data-types/string)
- `indices_or_keys` — A list of zero or more arguments each of which can be either string or integer. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Float value if it exists, otherwise returns `0`. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_extract_float('{"a": "hello", "b": [-100, 200.0, 300]}', 'b', 2) AS res;
```

```response title=Response
┌─res─┐
│ 200 │
└─────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONEXTRACTINT_41583784: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Parses JSON and extracts a value of Int type.
"#,
    syntax: r#"json_extract_int(json[, indices_or_keys, ...])"#,
    arguments: r#"- `json` — JSON string to parse. [`String`](/reference/data-types/string)
- `indices_or_keys` — A list of zero or more arguments each of which can be either string or integer. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns an Int value if it exists, otherwise returns `0`. [`Int64`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_extract_int('{"a": "hello", "b": [-100, 200.0, 300]}', 'b', 1) AS res;
```

```response title=Response
┌──res─┐
│ -100 │
└──────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONEXTRACTKEYS_B8C69002: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Parses a JSON string and extracts the keys.
"#,
    syntax: r#"json_extract_keys(json[, indices_or_keys, ...])"#,
    arguments: r#"- `json` — JSON string to parse. [`String`](/reference/data-types/string)
- `indices_or_keys` — A list of zero or more arguments each of which can be either string or integer. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array with the keys of the JSON object. [`Array(String)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_extract_keys('{"a": "hello", "b": [-100, 200.0, 300]}') AS res;
```

```response title=Response
┌─res─────────┐
│ ['a','b']   │
└─────────────┘
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONEXTRACTKEYSANDVALUES_B907A3BF: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Parses key-value pairs from a JSON where the values are of the given data type.
"#,
    syntax: r#"json_extract_keys_and_values(json[, indices_or_keys, ...], value_type)"#,
    arguments: r#"- `json` — JSON string to parse. [`String`](/reference/data-types/string)
- `indices_or_keys` — A list of zero or more arguments each of which can be either string or integer. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint)
- `value_type` — data type of the values. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array of tuples with the parsed key-value pairs. [`Array(Tuple(String, value_type))`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_extract_keys_and_values('{"x": {"a": 5, "b": 7, "c": 11}}', 'x', 'Int8') AS res
```

```response title=Response
┌─res────────────────────────┐
│ [('a',5),('b',7),('c',11)] │
└────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONEXTRACTRAW_453C12CA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns a part of JSON as unparsed string.
"#,
    syntax: r#"json_extract_raw(json[, indices_or_keys, ...])"#,
    arguments: r#"- `json` — JSON string to parse. [`String`](/reference/data-types/string)
- `indices_or_keys` — A list of zero or more arguments each of which can be either string or integer. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns the part of JSON as an unparsed string. If the part does not exist or has a wrong type, an empty string will be returned. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_extract_raw('{"a": "hello", "b": [-100, 200.0, 300]}', 'b') AS res;
```

```response title=Response
┌─res──────────────┐
│ [-100,200.0,300] │
└──────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONEXTRACTSTRING_0F970CEA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Parses JSON and extracts a value of String type.
"#,
    syntax: r#"json_extract_string(json[, indices_or_keys, ...])"#,
    arguments: r#"- `json` — JSON string to parse. [`String`](/reference/data-types/string)
- `indices_or_keys` — A list of zero or more arguments each of which can be either string or integer. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a String value if it exists, otherwise returns an empty string. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_extract_string('{"a": "hello", "b": [-100, 200.0, 300]}', 'a') AS res;
```

```response title=Response
┌─res───┐
│ hello │
└───────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONHAS_DB81890B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks for the existence of the provided value(s) in the JSON document.
"#,
    syntax: r#"json_has_path(json[ ,indices_or_keys, ...])"#,
    arguments: r#"- `json` — JSON string to parse [`String`](/reference/data-types/string)
- `[ ,indices_or_keys, ...]` — A list of zero or more arguments. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if the value exists in `json`, otherwise `0` [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_has_path('{"a": "hello", "b": [-100, 200.0, 300]}', 'b') = 1;
SELECT json_has_path('{"a": "hello", "b": [-100, 200.0, 300]}', 'b', 4) = 0;
```

```response title=Response
1
0
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONLENGTH_EB27AAF0: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Return the length of a JSON array or a JSON object.
If the value does not exist or has the wrong type, `0` will be returned.
"#,
    syntax: r#"json_length(json [, indices_or_keys, ...])"#,
    arguments: r#"- `json` — JSON string to parse [`String`](/reference/data-types/string)
- `[, indices_or_keys, ...]` — Optional. A list of zero or more arguments. [`String`](/reference/data-types/string) or [`(U)Int8/16/32/64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns the length of the JSON array or JSON object, otherwise returns `0` if the value does not exist or has the wrong type. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_length('{"a": "hello", "b": [-100, 200.0, 300]}', 'b') = 3;
SELECT json_length('{"a": "hello", "b": [-100, 200.0, 300]}') = 2;
```

```response title=Response
1
1
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONMERGEPATCH_50E9AC82: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the merged JSON object string which is formed by merging multiple JSON objects.
"#,
    syntax: r#"json_merge_patch(json1[, json2, ...])"#,
    arguments: r#"- `json1[, json2, ...]` — One or more strings with valid JSON. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the merged JSON object string, if the JSON object strings are valid. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_merge_patch('{"a":1}', '{"name": "joey"}', '{"name": "tom"}', '{"name": "zoey"}') AS res;
```

```response title=Response
┌─res───────────────────┐
│ {"a":1,"name":"zoey"} │
└───────────────────────┘
```
"#,
    introduced_in: r#"23.10.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSONTYPE_477B28BE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Return the type of a JSON value. If the value does not exist, `Null=0` will be returned.
"#,
    syntax: r#"json_type(json[, indices_or_keys, ...])"#,
    arguments: r#"- `json` — JSON string to parse [`String`](/reference/data-types/string)
- `json[, indices_or_keys, ...]` — A list of zero or more arguments, each of which can be either string or integer. [`String`](/reference/data-types/string) or [`(U)Int8/16/32/64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns the type of a JSON value as a string, otherwise if the value doesn't exist it returns `Null=0` [`Enum`](/reference/data-types/enum)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT json_type('{"a": "hello", "b": [-100, 200.0, 300]}') = 'Object';
SELECT json_type('{"a": "hello", "b": [-100, 200.0, 300]}', 'a') = 'String';
SELECT json_type('{"a": "hello", "b": [-100, 200.0, 300]}', 'b') = 'Array';
```

```response title=Response
1
1
1
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LAG_74745889: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns a value evaluated at the row that is at a specified physical offset before the current row within the ordered frame.
This function is similar to [`lagInFrame`](/reference/functions/window-functions/lagInFrame), but always uses the `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING` frame.

**Syntax**

```sql
lag(x[, offset[, default]])
  OVER ([[PARTITION BY grouping_column] [ORDER BY sorting_column]] | [window_name])
FROM table_name
WINDOW window_name as ([[PARTITION BY grouping_column] [ORDER BY sorting_column])
```

For more detail on window function syntax see: [Window Functions - Syntax](/reference/functions/window-functions/index#syntax).

**Parameters**

- `x` — Column name.
- `offset` — Offset to apply. [(U)Int*](/reference/data-types/int-uint). (Optional - `1` by default).
- `default` — Value to return if calculated row exceeds the boundaries of the window frame. (Optional - default value of column type when omitted).

**Returned value**

- Value evaluated at the row that is at a specified physical offset before the current row within the ordered frame.

**Example**

This example looks at historical data for a specific stock and uses the `lag` function to calculate a day-to-day delta and percentage change in the closing price of the stock.

```sql title="Query"
CREATE TABLE stock_prices
(
    `date`   Date,
    `open`   Float32, -- opening price
    `high`   Float32, -- daily high
    `low`    Float32, -- daily low
    `close`  Float32, -- closing price
    `volume` UInt32   -- trade volume
)
Engine = MemoryStore;

INSERT INTO stock_prices FORMAT sql_values
    ('2024-06-03', 113.62, 115.00, 112.00, 115.00, 438392000),
    ('2024-06-04', 115.72, 116.60, 114.04, 116.44, 403324000),
    ('2024-06-05', 118.37, 122.45, 117.47, 122.44, 528402000),
    ('2024-06-06', 124.05, 125.59, 118.32, 121.00, 664696000),
    ('2024-06-07', 119.77, 121.69, 118.02, 120.89, 412386000);
```

```sql title="Query"
SELECT
    date,
    close,
    lag(close, 1, close) OVER (ORDER BY date ASC) AS previous_day_close,
    COALESCE(ROUND(close - previous_day_close, 2)) AS delta,
    COALESCE(ROUND((delta / previous_day_close) * 100, 2)) AS percent_change
FROM stock_prices
ORDER BY date DESC
```

```response title="Response"
   ┌───────date─┬──close─┬─previous_day_close─┬─delta─┬─percent_change─┐
1. │ 2024-06-07 │ 120.89 │                121 │ -0.11 │          -0.09 │
2. │ 2024-06-06 │    121 │             122.44 │ -1.44 │          -1.18 │
3. │ 2024-06-05 │ 122.44 │             116.44 │     6 │           5.15 │
4. │ 2024-06-04 │ 116.44 │                115 │  1.44 │           1.25 │
5. │ 2024-06-03 │    115 │                115 │     0 │              0 │
   └────────────┴────────┴────────────────────┴───────┴────────────────┘
```"#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_LAGINFRAME_F664A08B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns a value evaluated at the row that is at a specified physical offset row before the current row within the ordered frame.

<Warning>
`lagInFrame` behavior differs from the standard SQL `lag` window function.
The window function `lagInFrame` respects the window frame.
To get behavior identical to the `lag`, use `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING`.
</Warning>

**Syntax**

```sql
lagInFrame(x[, offset[, default]])
  OVER ([[PARTITION BY grouping_column] [ORDER BY sorting_column]
        [ROWS, RANGE, or GROUPS expression_to_bound_rows_withing_the_group]] | [window_name])
FROM table_name
WINDOW window_name as ([[PARTITION BY grouping_column] [ORDER BY sorting_column])
```

For more detail on window function syntax see: [Window Functions - Syntax](/reference/functions/window-functions/index#syntax).

**Parameters**
- `x` — Column name.
- `offset` — Offset to apply. [(U)Int*](/reference/data-types/int-uint). (Optional - `1` by default).
- `default` — Value to return if calculated row exceeds the boundaries of the window frame. (Optional - default value of column type when omitted).

**Returned value**

- Value evaluated at the row that is at a specified physical offset before the current row within the ordered frame.

**Example**

This example looks at historical data for a specific stock and uses the `lagInFrame` function to calculate a day-to-day delta and percentage change in the closing price of the stock.

```sql title="Query"
CREATE TABLE stock_prices
(
    `date`   Date,
    `open`   Float32, -- opening price
    `high`   Float32, -- daily high
    `low`    Float32, -- daily low
    `close`  Float32, -- closing price
    `volume` UInt32   -- trade volume
)
Engine = MemoryStore;

INSERT INTO stock_prices FORMAT sql_values
    ('2024-06-03', 113.62, 115.00, 112.00, 115.00, 438392000),
    ('2024-06-04', 115.72, 116.60, 114.04, 116.44, 403324000),
    ('2024-06-05', 118.37, 122.45, 117.47, 122.44, 528402000),
    ('2024-06-06', 124.05, 125.59, 118.32, 121.00, 664696000),
    ('2024-06-07', 119.77, 121.69, 118.02, 120.89, 412386000);
```

```sql title="Query"
SELECT
    date,
    close,
    lagInFrame(close, 1, close) OVER (ORDER BY date ASC
       ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
     ) AS previous_day_close,
    COALESCE(ROUND(close - previous_day_close, 2)) AS delta,
    COALESCE(ROUND((delta / previous_day_close) * 100, 2)) AS percent_change
FROM stock_prices
ORDER BY date DESC
```

```response title="Response"
   ┌───────date─┬──close─┬─previous_day_close─┬─delta─┬─percent_change─┐
1. │ 2024-06-07 │ 120.89 │                121 │ -0.11 │          -0.09 │
2. │ 2024-06-06 │    121 │             122.44 │ -1.44 │          -1.18 │
3. │ 2024-06-05 │ 122.44 │             116.44 │     6 │           5.15 │
4. │ 2024-06-04 │ 116.44 │                115 │  1.44 │           1.25 │
5. │ 2024-06-03 │    115 │                115 │     0 │              0 │
   └────────────┴────────┴────────────────────┴───────┴────────────────┘
```"#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_LAST_VALUE_A5518772: FunctionDocumentation = FunctionDocumentation {
    description: r#""#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#""#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_LEAD_13EDBE8B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns a value evaluated at the row that is offset rows after the current row within the ordered frame.
This function is similar to [`leadInFrame`](/reference/functions/window-functions/leadInFrame), but always uses the `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING` frame.

**Syntax**

```sql
lead(x[, offset[, default]])
  OVER ([[PARTITION BY grouping_column] [ORDER BY sorting_column]] | [window_name])
FROM table_name
WINDOW window_name as ([[PARTITION BY grouping_column] [ORDER BY sorting_column])
```

For more detail on window function syntax see: [Window Functions - Syntax](/reference/functions/window-functions/index#syntax).

**Parameters**

- `x` — Column name.
- `offset` — Offset to apply. [(U)Int*](/reference/data-types/int-uint). (Optional - `1` by default).
- `default` — Value to return if calculated row exceeds the boundaries of the window frame. (Optional - default value of column type when omitted).

**Returned value**

- value evaluated at the row that is offset rows after the current row within the ordered frame.

**Example**

This example looks at [historical data](https://www.kaggle.com/datasets/sazidthe1/nobel-prize-data) for Nobel Prize winners and uses the `lead` function to return a list of successive winners in the physics category.

```sql title="Query"
CREATE OR REPLACE VIEW nobel_prize_laureates
AS SELECT *
FROM file('nobel_laureates_data.csv');
```

```sql title="Query"
SELECT
    fullName,
    lead(year, 1, year) OVER (PARTITION BY category ORDER BY year ASC
      ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    ) AS year,
    category,
    motivation
FROM nobel_prize_laureates
WHERE category = 'physics'
ORDER BY year DESC
LIMIT 9
```

```response title="Query"
   ┌─fullName─────────┬─year─┬─category─┬─motivation─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
1. │ Anne L Huillier  │ 2023 │ physics  │ for experimental methods that generate attosecond pulses of light for the study of electron dynamics in matter                     │
2. │ Pierre Agostini  │ 2023 │ physics  │ for experimental methods that generate attosecond pulses of light for the study of electron dynamics in matter                     │
3. │ Ferenc Krausz    │ 2023 │ physics  │ for experimental methods that generate attosecond pulses of light for the study of electron dynamics in matter                     │
4. │ Alain Aspect     │ 2022 │ physics  │ for experiments with entangled photons establishing the violation of Bell inequalities and  pioneering quantum information science │
5. │ Anton Zeilinger  │ 2022 │ physics  │ for experiments with entangled photons establishing the violation of Bell inequalities and  pioneering quantum information science │
6. │ John Clauser     │ 2022 │ physics  │ for experiments with entangled photons establishing the violation of Bell inequalities and  pioneering quantum information science │
7. │ Giorgio Parisi   │ 2021 │ physics  │ for the discovery of the interplay of disorder and fluctuations in physical systems from atomic to planetary scales                │
8. │ Klaus Hasselmann │ 2021 │ physics  │ for the physical modelling of Earths climate quantifying variability and reliably predicting global warming                        │
9. │ Syukuro Manabe   │ 2021 │ physics  │ for the physical modelling of Earths climate quantifying variability and reliably predicting global warming                        │
   └──────────────────┴──────┴──────────┴────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```"#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_LEADINFRAME_1BA78261: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns a value evaluated at the row that is offset rows after the current row within the ordered frame.

<Warning>
`leadInFrame` behavior differs from the standard SQL `lead` window function.
The window function `leadInFrame` respects the window frame.
To get behavior identical to the `lead`, use `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING`.
</Warning>

**Syntax**

```sql
leadInFrame(x[, offset[, default]])
  OVER ([[PARTITION BY grouping_column] [ORDER BY sorting_column]
        [ROWS, RANGE, or GROUPS expression_to_bound_rows_withing_the_group]] | [window_name])
FROM table_name
WINDOW window_name as ([[PARTITION BY grouping_column] [ORDER BY sorting_column])
```

For more detail on window function syntax see: [Window Functions - Syntax](/reference/functions/window-functions/index#syntax).

**Parameters**
- `x` — Column name.
- `offset` — Offset to apply. [(U)Int*](/reference/data-types/int-uint). (Optional - `1` by default).
- `default` — Value to return if calculated row exceeds the boundaries of the window frame. (Optional - default value of column type when omitted).

**Returned value**

- value evaluated at the row that is offset rows after the current row within the ordered frame.

**Example**

This example looks at [historical data](https://www.kaggle.com/datasets/sazidthe1/nobel-prize-data) for Nobel Prize winners and uses the `leadInFrame` function to return a list of successive winners in the physics category.

```sql title="Query"
CREATE OR REPLACE VIEW nobel_prize_laureates
AS SELECT *
FROM file('nobel_laureates_data.csv');
```

```sql title="Query"
SELECT
    fullName,
    leadInFrame(year, 1, year) OVER (PARTITION BY category ORDER BY year ASC
      ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    ) AS year,
    category,
    motivation
FROM nobel_prize_laureates
WHERE category = 'physics'
ORDER BY year DESC
LIMIT 9
```

```response title="Response"
   ┌─fullName─────────┬─year─┬─category─┬─motivation─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
1. │ Anne L Huillier  │ 2023 │ physics  │ for experimental methods that generate attosecond pulses of light for the study of electron dynamics in matter                     │
2. │ Pierre Agostini  │ 2023 │ physics  │ for experimental methods that generate attosecond pulses of light for the study of electron dynamics in matter                     │
3. │ Ferenc Krausz    │ 2023 │ physics  │ for experimental methods that generate attosecond pulses of light for the study of electron dynamics in matter                     │
4. │ Alain Aspect     │ 2022 │ physics  │ for experiments with entangled photons establishing the violation of Bell inequalities and  pioneering quantum information science │
5. │ Anton Zeilinger  │ 2022 │ physics  │ for experiments with entangled photons establishing the violation of Bell inequalities and  pioneering quantum information science │
6. │ John Clauser     │ 2022 │ physics  │ for experiments with entangled photons establishing the violation of Bell inequalities and  pioneering quantum information science │
7. │ Giorgio Parisi   │ 2021 │ physics  │ for the discovery of the interplay of disorder and fluctuations in physical systems from atomic to planetary scales                │
8. │ Klaus Hasselmann │ 2021 │ physics  │ for the physical modelling of Earths climate quantifying variability and reliably predicting global warming                        │
9. │ Syukuro Manabe   │ 2021 │ physics  │ for the physical modelling of Earths climate quantifying variability and reliably predicting global warming                        │
   └──────────────────┴──────┴──────────┴────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```"#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_LEAST_8451FC65: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the smallest value among the arguments.
`NULL` arguments are ignored.

- For arrays, returns the lexicographically least array.
- For DateTime types, the result type is promoted to the largest type (e.g., DateTime64 if mixed with DateTime32).

:::note Use setting `least_greatest_legacy_null_behavior` to change `NULL` behavior
NULL arguments are ignored.
To retain the previous behavior, set setting `least_greatest_legacy_null_behavior` (default: `false`) to `true`.
:::
"#,
    syntax: r#"least(x1[, x2, ...])"#,
    arguments: r#"- `x1[, x2, ...]` — A single value or multiple values to compare. All arguments must be of comparable types. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the least value among the arguments, promoted to the largest compatible type. [`Any`](/reference/data-types)"#,
    examples: r#"**Numeric types**

```sql title=Query
-- The type returned is a Float64 as the UInt8 must be promoted to 64 bit for the comparison.
SELECT least(1, 2, to_uint8(3), 3.) AS result, toTypeName(result) AS type;
```

```response title=Response
┌─result─┬─type────┐
│      1 │ Float64 │
└────────┴─────────┘
```

**Arrays**

```sql title=Query
SELECT least(['hello'], ['there'], ['world']);
```

```response title=Response
┌─least(['hell⋯ ['world'])─┐
│ ['hello']                │
└──────────────────────────┘
```

**DateTime types**

```sql title=Query
-- The type returned is a DateTime64 as the DateTime32 must be promoted to 64 bit for the comparison.
SELECT least(to_datetime32('2025-01-02 12:00:00'), to_datetime64('2025-01-01 12:00:00.000', 3));
```

```response title=Response
┌─least(to_date⋯0.000', 3))─┐
│  2025-01-01 12:00:00.000 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Conditional"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LEFT_811882FE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns a substring of string `s` with a specified `offset` starting from the left."#,
    syntax: r#"left(s, offset)"#,
    arguments: r#"- `s` — The string to calculate a substring from. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring)
- `offset` — The number of bytes of the offset. [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns:
- For positive `offset`, a substring of `s` with `offset` many bytes, starting from the left of the string.
- For negative `offset`, a substring of `s` with `length(s) - |offset|` bytes, starting from the left of the string.
- An empty string if `length` is `0`.
     [`String`](/reference/data-types/string)"#,
    examples: r#"**Positive offset**

```sql title=Query
SELECT left('Hello World', 5)
```

```response title=Response
Hello
```

**Negative offset**

```sql title=Query
SELECT left('Hello World', -6)
```

```response title=Response
Hello
```
"#,
    introduced_in: r#"22.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LEFTPAD_F7B6F954: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Pads a string from the left with spaces or with a specified string (multiple times, if needed) until the resulting string reaches the specified `length`."#,
    syntax: r#"left_pad(string, length[, pad_string])"#,
    arguments: r#"- `string` — Input string that should be padded. [`String`](/reference/data-types/string)
- `length` — The length of the resulting string. If the value is smaller than the input string length, then the input string is shortened to `length` characters. [`(U)Int*`](/reference/data-types/int-uint)
- `pad_string` — Optional. The string to pad the input string with. If not specified, then the input string is padded with spaces. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a left-padded string of the given length. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT left_pad('abc', 7, '*'), left_pad('def', 7)
```

```response title=Response
┌─left_pad('abc', 7, '*')─┬─left_pad('def', 7)─┐
│ ****abc                │     def           │
└────────────────────────┴───────────────────┘
```
"#,
    introduced_in: r#"21.8.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LENGTH_2FA47F7C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the length of a string or array.

- For String or FixedString arguments: calculates the number of bytes in the string.
- For Array arguments: calculates the number of elements in the array.
- For QBit arguments: calculates the dimension of the vector.
- If applied to a FixedString or QBit argument, the function is a constant expression.

Please note that the number of bytes in a string is not the same as the number of
Unicode "code points" and it is not the same as the number of Unicode "grapheme clusters"
(what we usually call "characters") and it is not the same as the visible string width.

It is ok to have ASCII NULL bytes in strings, and they will be counted as well.
"#,
    syntax: r#"length(x)"#,
    arguments: r#"- `x` — Value for which to calculate the number of bytes (for String/FixedString), elements (for Array), or the dimension (for QBit). [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring) or [`Array(T)`](/reference/data-types/array) or [`QBit`](/reference/data-types/qbit)"#,
    parameters: r#""#,
    returned_value: r#"Returns the number of bytes in the String/FixedString `x`, the number of elements in array `x`, or the dimension of the QBit `x` [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**String example**

```sql title=Query
SELECT length('Hello, world!')
```

```response title=Response
13
```

**Array example**

```sql title=Query
SELECT length(['Hello', 'world'])
```

```response title=Response
2
```

**QBit example**

```sql title=Query
SELECT length([0, 0, 0, 0, 0, 0, 0, 0]::QBit(Float32, 8))
```

```response title=Response
8
```

**constexpr example**

```sql title=Query
WITH 'hello' || to_string(number) AS str
SELECT str,
is_constant(length(str)) AS str_length_is_constant,
is_constant(length(str::FixedString(6))) AS fixed_str_length_is_constant
FROM numbers(3)
```

```response title=Response
┌─str────┬─str_length_is_constant─┬─fixed_str_length_is_constant─┐
│ hello0 │                      0 │                            1 │
│ hello1 │                      0 │                            1 │
│ hello2 │                      0 │                            1 │
└────────┴────────────────────────┴──────────────────────────────┘
```

**unicode example**

```sql title=Query
SELECT 'café' AS str1, length(str1), length_utf8(str1), normalizeUTF8NFKD(str1) AS str2, length(str2), length_utf8(str2)
```

```response title=Response
┌─str1─┬─length(str1)─┬─length_utf8(str1)─┬─str2─┬─length(str2)─┬─length_utf8(str2)─┐
│ café │            5 │                4 │ café │            6 │                5 │
└──────┴──────────────┴──────────────────┴──────┴──────────────┴──────────────────┘
```

**ascii_vs_utf8 example**

```sql title=Query
SELECT 'ábc' AS str, length(str), length_utf8(str)
```

```response title=Response
┌─str─┬─length(str)──┬─length_utf8(str)─┐
│ ábc │            4 │               3 │
└─────┴──────────────┴─────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LENGTHUTF8_BA1515BF: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the length of a string in Unicode code points rather than in bytes or characters.
To calculate the length of a string in bytes, use the [`length`](/reference/functions/regular-functions/array-functions#length) function.
It assumes that the string contains valid UTF-8 encoded text.
If this assumption is violated, no exception is thrown and the result is undefined.
"#,
    syntax: r#"length_utf8(s)"#,
    arguments: r#"- `s` — String containing valid UTF-8 encoded text. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Length of the string `s` in Unicode code points. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT length_utf8('Hello, café!')
```

```response title=Response
┌─length_utf8('Hello, café!')─┐
│                         12 │
└────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LIKE_BE1AB163: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns whether string `haystack` matches the `LIKE` expression `pattern`.

A `LIKE` expression can contain normal characters and the following metasymbols:

- `%` indicates an arbitrary number of arbitrary characters (including zero characters).
- `_` indicates a single arbitrary character.
- `\` is for escaping literals `%`, `_` and `\`.

Matching is based on UTF-8, e.g. `_` matches the Unicode code point `¥` which is represented in UTF-8 using two bytes.

If the haystack or the `LIKE` expression are not valid UTF-8, the behavior is undefined.

No automatic Unicode normalization is performed, you can use the `normalizeUTF8*` functions for that.

To match against literal `%`, `_` and `\` (which are `LIKE` metacharacters), prepend them with a backslash: `\%`, `\_` and `\\`.
The backslash loses its special meaning (i.e. is interpreted literally) if it prepends a character different than `%`, `_` or `\`.

:::note
The engine requires backslashes in strings [to be quoted as well](/reference/syntax#string), so you would actually need to write `\\%`, `\\_` and `\\\\`.
:::

For `LIKE` expressions of the form `%needle%`, the function is as fast as the `position` function.
All other LIKE expressions are internally converted to a regular expression and executed with a performance similar to function `match`.

## ESCAPE clause

The optional `ESCAPE` clause specifies a custom escape character (must be a single ASCII character).
When provided, the custom escape character replaces the default backslash for escaping `%` and `_` metacharacters.
The escape character can escape three things: `%` (literal percent), `_` (literal underscore), and itself (literal escape character).
When a custom escape character is used, the backslash has no special meaning and is treated as a literal character.
"#,
    syntax: r#"like(haystack, pattern[, escape_character])
-- haystack LIKE pattern [ESCAPE 'escape_character']"#,
    arguments: r#"- `haystack` — String in which the search is performed. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring)
- `pattern` — `LIKE` pattern to match against. Can contain `%` (matches any number of characters), `_` (matches single character), and `\` for escaping. [`String`](/reference/data-types/string)
- `escape_character` — Optional single-character string to use as the escape character instead of `\`. Default: `\`. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if the string matches the `LIKE` pattern, otherwise `0`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"```sql
SELECT like('DataStream', '%Stream'), like('DataStream', 'Data_tream'), like('DataStream', '%SQL%');
```

```text
1	1	0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String Search"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LOG_DC1D71BB: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the natural logarithm of the argument."#,
    syntax: r#"ln(x)"#,
    arguments: r#"- `x` — The number for which to compute the natural logarithm of. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the natural logarithm of `x`. [`Float*`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT ln(10);
```

```response title=Response
2.302585092994046
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LOG10_D535E755: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the decimal logarithm of the argument."#,
    syntax: r#"log10(x)"#,
    arguments: r#"- `x` — Number for which to compute the decimal logarithm of. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the decimal logarithm of `x`. [`Float*`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT log10(100);
```

```response title=Response
2
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LOG2_7B1A5A4D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the binary logarithm of the argument."#,
    syntax: r#"log2(x)"#,
    arguments: r#"- `x` — The number for which to compute the binary logarithm of. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the binary logarithm of `x`. [`Float*`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT log2(8);
```

```response title=Response
3
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LOWER_81E073B4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an ASCII string to lowercase."#,
    syntax: r#"lower(s)"#,
    arguments: r#"- `s` — A string to convert to lowercase. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a lowercase string from `s`. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT lower('DATASTREAM');
```

```text
datastream
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LOWERUTF8_80E481FE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Converts a string to lowercase, assuming that the string contains valid UTF-8 encoded text. If this assumption is violated, no exception is thrown and the result is undefined."#,
    syntax: r#"lower_utf8(input)"#,
    arguments: r#"- `input` — Input string to convert to lowercase. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a lowercase string. [`String`](/reference/data-types/string)"#,
    examples: r#"**first**

```sql title=Query
SELECT lower_utf8('München') as Lowerutf8;
```

```response title=Response
münchen
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MAP_1D78DC8E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Creates a value of type `Map(key, value)` from key-value pairs."#,
    syntax: r#"map(key1, value1[, key2, value2, ...])"#,
    arguments: r#"- `key_n` — The keys of the map entries. [`Any`](/reference/data-types)
- `value_n` — The values of the map entries. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns a map containing key:value pairs. [`Map(Any, Any)`](/reference/data-types/map)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT map('key1', number, 'key2', number * 2) FROM numbers(3)
```

```response title=Response
{'key1':0,'key2':0}
{'key1':1,'key2':2}
{'key1':2,'key2':4}
```
"#,
    introduced_in: r#"21.1.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MAPADD_425856B4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Collect all the keys and sum corresponding values."#,
    syntax: r#"map_add(arg1[, arg2, ...])"#,
    arguments: r#"- `arg1[, arg2, ...]` — Maps or tuples of two arrays in which items in the first array represent keys, and the second array contains values for each key. [`Map(K, V)`](/reference/data-types/map) or [`Tuple(Array(T), Array(T))`](/reference/data-types/tuple)"#,
    parameters: r#""#,
    returned_value: r#"Returns a map or returns a tuple, where the first array contains the sorted keys and the second array contains values. [`Map(K, V)`](/reference/data-types/map) or [`Tuple(Array(T), Array(T))`](/reference/data-types/tuple)"#,
    examples: r#"**With Map type**

```sql title=Query
SELECT map_add(map(1, 1), map(1, 1))
```

```response title=Response
{1:2}
```

**With tuple**

```sql title=Query
SELECT map_add(([to_uint8(1), 2], [1, 1]), ([to_uint8(1), 2], [1, 1]))
```

```response title=Response
([1, 2], [2, 2])
```
"#,
    introduced_in: r#"20.7.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MAPAPPLY_186AC663: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Applies a function to each element of a map."#,
    syntax: r#"map_apply(func, map)"#,
    arguments: r#"- `func` — Lambda function. [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `map` — Map to apply function to. [`Map(K, V)`](/reference/data-types/map)"#,
    parameters: r#""#,
    returned_value: r#"Returns a new map obtained from the original map by application of `func` for each element. [`Map(K, V)`](/reference/data-types/map)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT map_apply((k, v) -> (k, v * 2), map('k1', 1, 'k2', 2))
```

```response title=Response
{'k1':2,'k2':4}
```
"#,
    introduced_in: r#"22.3.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_MAPCONCAT_9BEED1E9: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Concatenates multiple maps based on the equality of their keys.
If elements with the same key exist in more than one input map, all elements are added to the result map, but only the first one is accessible via operator []."#,
    syntax: r#"map_concat(maps)"#,
    arguments: r#"- `maps` — Arbitrarily many maps. [`Map`](/reference/data-types/map)"#,
    parameters: r#""#,
    returned_value: r#"Returns a map with concatenated maps passed as arguments. [`Map`](/reference/data-types/map)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT map_concat(map('k1', 'v1'), map('k2', 'v2'))
```

```response title=Response
{'k1':'v1','k2':'v2'}
```
"#,
    introduced_in: r#"23.4.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MAPCONTAINSKEY_559AB2A6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Determines if a key is contained in a map."#,
    syntax: r#"map_contains_key(map, key)"#,
    arguments: r#"- `map` — Map to search in. [`Map(K, V)`](/reference/data-types/map)
- `key` — Key to search for. Type must match the key type of the map. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns 1 if map contains key, 0 if not. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT map_contains_key(map('k1', 'v1', 'k2', 'v2'), 'k1')
```

```response title=Response
1
```
"#,
    introduced_in: r#"21.2.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MAPEXTRACTKEYLIKE_5E7B7456: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Give a map with string keys and a `LIKE` pattern, this function returns a map with elements where the key matches the pattern."#,
    syntax: r#"map_filter_keys_like(map, pattern)"#,
    arguments: r#"- `map` — Map to extract from. [`Map(K, V)`](/reference/data-types/map)
- `pattern` — Pattern to match keys against. [`const String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a map containing elements the key matching the specified pattern. If no elements match the pattern, an empty map is returned. [`Map(K, V)`](/reference/data-types/map)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE tab (a Map(String, String))
ENGINE = ColumnStore
ORDER BY tuple();

INSERT INTO tab SELECT map('abc', 'abc', 'def', 'def') UNION ALL SELECT map('hij', 'hij', 'klm', 'klm');

SELECT map_filter_keys_like(a, 'a%') FROM tab;
```

```response title=Response
┌─map_filter_keys_like(a, 'a%')─┐
│ {'abc':'abc'}              │
│ {}                         │
└────────────────────────────┘
```
"#,
    introduced_in: r#"23.4.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MAPFILTER_FB21CD8D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Filters a map by applying a function to each map element."#,
    syntax: r#"map_filter(func, map)"#,
    arguments: r#"- `func` — Lambda function. [`Lambda function`](/reference/functions/regular-functions/overview#arrow-operator-and-lambda)
- `map` — Map to filter. [`Map(K, V)`](/reference/data-types/map)"#,
    parameters: r#""#,
    returned_value: r#"Returns a map containing only the elements in the map for which `func` returns something other than `0`. [`Map(K, V)`](/reference/data-types/map)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT map_filter((k, v) -> v > 1, map('k1', 1, 'k2', 2))
```

```response title=Response
{'k2':2}
```
"#,
    introduced_in: r#"22.3.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(true),
};

pub static DOC_MAPFROMARRAYS_FB4B6F81: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Creates a map from an array or map of keys and an array or map of values.
The function is a convenient alternative to syntax `CAST([...], 'Map(key_type, value_type)')`."#,
    syntax: r#"map_from_arrays(keys, values)"#,
    arguments: r#"- `keys` — Array or map of keys to create the map from. [`Array`](/reference/data-types/array) or [`Map`](/reference/data-types/map)
- `values` — Array or map of values to create the map from. [`Array`](/reference/data-types/array) or [`Map`](/reference/data-types/map)"#,
    parameters: r#""#,
    returned_value: r#"Returns a map with keys and values constructed from the key array and value array/map. [`Map`](/reference/data-types/map)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT map_from_arrays(['a', 'b', 'c'], [1, 2, 3])
```

```response title=Response
{'a':1,'b':2,'c':3}
```

**With map inputs**

```sql title=Query
SELECT map_from_arrays([1, 2, 3], map('a', 1, 'b', 2, 'c', 3))
```

```response title=Response
{1:('a', 1), 2:('b', 2), 3:('c', 3)}
```
"#,
    introduced_in: r#"23.3.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MAPKEYS_E20E4908: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns an array containing the keys of a map, in their stored order."#,
    syntax: r#"map_keys(map)"#,
    arguments: r#"- `map` — Map to extract keys from. [`Map(K, V)`](/reference/data-types/map)"#,
    parameters: r#""#,
    returned_value: r#"Returns array containing all keys from the map. [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT map_keys(map('k1', 'v1', 'k2', 'v2'))
```

```response title=Response
['k1','k2']
```
"#,
    introduced_in: r#"21.2.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MAPSUBTRACT_33294491: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Collect all the keys and subtract corresponding values."#,
    syntax: r#"map_subtract(arg1[, arg2, ...])"#,
    arguments: r#"- `arg1[, arg2, ...]` — Maps or tuples of two arrays in which items in the first array represent keys, and the second array contains values for each key. [`Map(K, V)`](/reference/data-types/map) or [`Tuple(Array(T), Array(T))`](/reference/data-types/tuple)"#,
    parameters: r#""#,
    returned_value: r#"Returns one map or tuple, where the first array contains the sorted keys and the second array contains values. [`Map(K, V)`](/reference/data-types/map) or [`Tuple(Array(T), Array(T))`](/reference/data-types/tuple)"#,
    examples: r#"**With Map type**

```sql title=Query
SELECT map_subtract(map(1, 1), map(1, 1))
```

```response title=Response
{1:0}
```

**With tuple map**

```sql title=Query
SELECT map_subtract(([to_uint8(1), 2], [to_int32(1), 1]), ([to_uint8(1), 2], [to_int32(2), 1]))
```

```response title=Response
([1, 2], [-1, 0])
```
"#,
    introduced_in: r#"20.7.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MAPUPDATE_A1081308: FunctionDocumentation = FunctionDocumentation {
    description: r#"
For two maps, returns the first map with values updated on the values for the corresponding keys in the second map."#,
    syntax: r#"map_update(map1, map2)"#,
    arguments: r#"- `map1` — The map to update. [`Map(K, V)`](/reference/data-types/map)
- `map2` — The map to use for updating. [`Map(K, V)`](/reference/data-types/map)"#,
    parameters: r#""#,
    returned_value: r#"Returns `map1` with values updated from values for the corresponding keys in `map2`. [`Map(K, V)`](/reference/data-types/map)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT map_update(map('key1', 0, 'key3', 0), map('key1', 10, 'key2', 10))
```

```response title=Response
{'key3':0,'key1':10,'key2':10}
```
"#,
    introduced_in: r#"22.3.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MAPVALUES_132089B0: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns an array containing the values of a map, in their stored order."#,
    syntax: r#"map_values(map)"#,
    arguments: r#"- `map` — Map to extract values from. [`Map(K, V)`](/reference/data-types/map)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array containing all the values from the map. [`Array(T)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT map_values(map('k1', 'v1', 'k2', 'v2'))
```

```response title=Response
['v1','v2']
```
"#,
    introduced_in: r#"21.2.0"#,
    categories: r#"Map"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MATCH_E3CC92C1: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks if a provided string matches the provided regular expression pattern.

This function uses the RE2 regular expression library. Please refer to [re2](https://github.com/google/re2/wiki/Syntax) for supported syntax.

Matching works under UTF-8 assumptions, e.g. `¥` uses two bytes internally but matching treats it as a single codepoint.
The regular expression must not contain NULL bytes.
If the haystack or the pattern are not valid UTF-8, the behavior is undefined.

Unlike re2's default behavior, `.` matches line breaks. To disable this, prepend the pattern with `(?-s)`.

The pattern is not anchored. To match the entire string, anchor the pattern yourself using `^` and `$`.

If you just want to search for substrings, you can use functions [`like`](#like) or [`position`](#position) instead, which work much faster than this function.

Alternative operator syntax: `haystack REGEXP pattern` or `haystack ~ pattern` (PostgreSQL-style).
"#,
    syntax: r#"regex_matches(haystack, pattern)"#,
    arguments: r#"- `haystack` — String in which the pattern is searched. [`String`](/reference/data-types/string)
- `pattern` — Regular expression pattern. Can be a constant or come from a column. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if the pattern matches, `0` otherwise. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Basic pattern matching**

```sql title=Query
SELECT regex_matches('Hello World', 'Hello.*')
```

```response title=Response
┌─regex_matches('Hello World', 'Hello.*')─┐
│                               1 │
└─────────────────────────────────┘
```

**Pattern not matching**

```sql title=Query
SELECT regex_matches('Hello World', 'goodbye.*')
```

```response title=Response
┌─regex_matches('Hello World', 'goodbye.*')─┐
│                                 0 │
└───────────────────────────────────┘
```

**Matching a substring**

```sql title=Query
SELECT regex_matches('abcde', 'b.*d'), regex_matches('abcde', '^b.*d$')
```

```response title=Response
┌─regex_matches('abcde', 'b.*d')─┬─regex_matches('abcde', '^b.*d$')─┐
│                      1 │                        0 │
└────────────────────────┴──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String Search"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_REALIZE_84802970: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Turns a constant into a full column containing a single value.
Full columns and constants are represented differently in memory.
Functions usually execute different code for normal and constant arguments, although the result should typically be the same.
This function can be used to debug this behavior."#,
    syntax: r#"materialize(x)"#,
    arguments: r#"- `x` — A constant. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns a full column containing the constant value. [`Any`](/reference/data-types)"#,
    examples: r#"**Usage example**

```sql title=Query
-- In the example below the `countMatches` function expects a constant second argument.
-- This behaviour can be debugged by using the `materialize` function to turn a constant into a full column,
-- verifying that the function throws an error for a non-constant argument.

SELECT countMatches('foobarfoo', 'foo');
SELECT countMatches('foobarfoo', materialize('foo'));
```

```response title=Response
2
Code: 44. DB::Exception: Received from localhost:9000. DB::Exception: Illegal type of argument #2 'pattern' of function countMatches, expected constant String, got String
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Other"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MAX_2FFE4E77: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Aggregate function that calculates the maximum across a group of values.
"#,
    syntax: r#"max(column)"#,
    arguments: r#"- `column` — Column name or expression. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"The maximum value across the group with type equal to that of the input. [`Any`](/reference/data-types)"#,
    examples: r#"**Simple max example**

```sql title=Query
CREATE TABLE employees (name String, salary UInt32) ENGINE = MemoryStore;
INSERT INTO employees VALUES ('Alice', 3000), ('Bob', 4000), ('Charlie', 3500);

SELECT max(salary) FROM employees;
```

```response title=Response
┌─max(salary)─┐
│        4000 │
└─────────────┘
```

**Max with GROUP BY**

```sql title=Query
CREATE TABLE sales (department String, revenue UInt32) ENGINE = MemoryStore;
INSERT INTO sales VALUES ('Engineering', 100000), ('Engineering', 120000), ('Marketing', 80000), ('Marketing', 90000);

SELECT department, max(revenue) FROM sales GROUP BY department ORDER BY department;
```

```response title=Response
┌─department──┬─max(revenue)─┐
│ Engineering │       120000 │
│ Marketing   │        90000 │
└─────────────┴──────────────┘
```

**Note about non-aggregate maximum**

```sql title=Query
-- If you need non-aggregate function to choose a maximum of two values, see greatest():
SELECT greatest(a, b) FROM table;
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_MD5_7F138A09: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the MD5 hash of the given string.
"#,
    syntax: r#"md5(s)"#,
    arguments: r#"- `s` — The input string to hash. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the MD5 hash of the given input string as a fixed-length string. [`FixedString(16)`](/reference/data-types/fixedstring)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT hex_encode(md5('abc'));
```

```response title=Response
┌─hex_encode(md5('abc'))──────────────────┐
│ 900150983CD24FB0D6963F7D28E17F72 │
└──────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Hash"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MEDIAN_E90A5C14: FunctionDocumentation = FunctionDocumentation {
    description: r#""#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#""#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_MEDIANDETERMINISTIC_F5197FDF: FunctionDocumentation = FunctionDocumentation {
    description: r#""#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#""#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_MEDIANEXACTWEIGHTED_6438E773: FunctionDocumentation = FunctionDocumentation {
    description: r#""#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#""#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_MEDIANTDIGEST_DEF95BB5: FunctionDocumentation = FunctionDocumentation {
    description: r#""#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#""#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_MEDIANTDIGESTWEIGHTED_6C5C5520: FunctionDocumentation = FunctionDocumentation {
    description: r#""#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#""#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_MEDIANTIMING_D4C7B01B: FunctionDocumentation = FunctionDocumentation {
    description: r#""#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#""#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_MEDIANTIMINGWEIGHTED_00843DFD: FunctionDocumentation = FunctionDocumentation {
    description: r#""#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#""#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_MIN_D8BD79CC: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Aggregate function that calculates the minimum across a group of values.
"#,
    syntax: r#"min(column)"#,
    arguments: r#"- `column` — Column name or expression. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the minimum value across the group with type equal to that of the input. [`Any`](/reference/data-types)"#,
    examples: r#"**Simple min example**

```sql title=Query
CREATE TABLE employees (name String, salary UInt32) ENGINE = MemoryStore;
INSERT INTO employees VALUES ('Alice', 3000), ('Bob', 4000), ('Charlie', 3500);

SELECT min(salary) FROM employees;
```

```response title=Response
┌─min(salary)─┐
│        3000 │
└─────────────┘
```

**Min with GROUP BY**

```sql title=Query
CREATE TABLE sales (department String, revenue UInt32) ENGINE = MemoryStore;
INSERT INTO sales VALUES ('Engineering', 100000), ('Engineering', 120000), ('Marketing', 80000), ('Marketing', 90000);

SELECT department, min(revenue) FROM sales GROUP BY department ORDER BY department;
```

```response title=Response
┌─department──┬─min(revenue)─┐
│ Engineering │       100000 │
│ Marketing   │        80000 │
└─────────────┴──────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_MULTIIF_E3F22A85: FunctionDocumentation = FunctionDocumentation {
    description: r#"Evaluates conditions in order and returns the branch value for the first true condition, or `else` when none is true. Zero and NULL conditions are false. All branch values must have a common result type. At execution, only the selected branch is evaluated. Constant expressions may be evaluated while planning; leading constant conditions skip branches that cannot be selected."#,
    syntax: r#"multiIf(cond_1, then_1, cond_2, then_2, ..., else)"#,
    arguments: r#"- `cond_N` — The N-th evaluated condition which controls if `then_N` is returned. [`UInt8`](/reference/data-types/int-uint) or [`Nullable(UInt8)`](/reference/data-types/nullable) or [`NULL`](/reference/syntax#null)
- `then_N` — The result of the function when `cond_N` is true. - `else` — The result of the function if none of the conditions is true."#,
    parameters: r#""#,
    returned_value: r#"Returns the result of `then_N` for matching `cond_N`, otherwise returns the `else` condition."#,
    examples: r#"**Example usage**

```sql title=Query
CREATE TABLE LEFT_RIGHT (left Nullable(UInt8), right Nullable(UInt8)) ENGINE = MemoryStore;
INSERT INTO LEFT_RIGHT VALUES (NULL, 4), (1, 3), (2, 2), (3, 1), (4, NULL);

SELECT
    left,
    right,
    multiIf(left < right, 'left is smaller', left > right, 'left is greater', left = right, 'Both equal', 'Null value') AS result
FROM LEFT_RIGHT;
```

```response title=Response
┌─left─┬─right─┬─result──────────┐
│ ᴺᵁᴸᴸ │     4 │ Null value      │
│    1 │     3 │ left is smaller │
│    2 │     2 │ Both equal      │
│    3 │     1 │ left is greater │
│    4 │  ᴺᵁᴸᴸ │ Null value      │
└──────┴───────┴─────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Conditional"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_NESTED_83D3784E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
This is a function used internally by the query engine and not meant to be used directly.

Returns the array of tuples from multiple arrays.

The first argument must be a constant array of Strings determining the names of the resulting Tuple.
The other arguments must be arrays of the same size."#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#"**nested**

```sql title=Query
SELECT nested(['keys', 'values'], ['key_1', 'key_2'], ['value_1','value_2'])
```
"#,
    introduced_in: r#"23.2.0"#,
    categories: r#"Internal"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_NONNEGATIVEDERIVATIVE_D90B4771: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes the non-negative derivative of `metric_column` with respect to `timestamp_column`.
This is a nonstandard window function, not part of standard SQL.

For each row, the derivative is computed against the *previous row in the window's evaluation order*, which is determined by the window's `ORDER BY` clause - not by `timestamp_column`.
The `timestamp_column` argument is read only to measure the elapsed time between the current row and that previous row; it does not order the rows itself.

<Warning>
`nonNegativeDerivative` does not order rows by `timestamp_column`; the window's `ORDER BY` does.
For the formula below to apply, `timestamp_column` must be strictly increasing in the window's evaluation order, so you should normally order the window by `timestamp_column` ascending (for example `... OVER (ORDER BY ts ASC)` together with `nonNegativeDerivative(metric, ts)`).
Whenever the elapsed time between the current row and the previous row is non-positive - which happens with `ORDER BY timestamp_column DESC` or with duplicate (equal) timestamps - the function returns `0` for that row instead of following the formula.
</Warning>

The result is the rate of change of the metric per `INTERVAL`, with any negative value clamped to `0`.
This is useful for monotonically increasing metrics, such as counters, where a decrease usually indicates a reset rather than a real negative rate.

**Syntax**

```sql
nonNegativeDerivative(metric_column, timestamp_column[, INTERVAL X UNITS])
  OVER ([[PARTITION BY grouping_column] [ORDER BY sorting_column]
        [ROWS, RANGE, or GROUPS expression_to_bound_rows_within_the_group]] | [window_name])
FROM table_name
WINDOW window_name AS ([PARTITION BY grouping_column] [ORDER BY sorting_column] [ROWS, RANGE, or GROUPS expression_to_bound_rows_within_the_group])
```

For more detail on window function syntax see: [Window Functions - Syntax](/reference/functions/window-functions/index#syntax).

**Arguments**

- `metric_column` — The column whose derivative is computed. [(U)Int*](/reference/data-types/int-uint) or [Float*](/reference/data-types/float).
- `timestamp_column` — The column used to measure the elapsed time between the current row and the previous row in the window order. It does not order the rows; the window's `ORDER BY` does, and should normally use this same column. [DateTime](/reference/data-types/datetime) or [DateTime64](/reference/data-types/datetime64).
- `INTERVAL X UNITS` — Optional. The time unit the result is scaled to. Defaults to `INTERVAL 1 SECOND`. Only fixed-length units are supported (`NANOSECOND`, `MICROSECOND`, `MILLISECOND`, `SECOND`, `MINUTE`, `HOUR`, `DAY`, `WEEK`); variable-length units (`MONTH`, `QUARTER`, `YEAR`) raise an exception.

**Returned value**

For each row, the value is computed as:

- `0` for the first row;
- `0` for any row whose elapsed time since the previous row is non-positive (that is, $\text{timestamp}_i - \text{timestamp}_{i-1} \le 0$, as happens with descending order or duplicate timestamps); and
- ${\text{metric}_i - \text{metric}_{i-1} \over \text{timestamp}_i - \text{timestamp}_{i-1}} * \text{interval}$ otherwise.

If the computed value would be negative, it is clamped to `0`. The return type is [Float64](/reference/data-types/float).

**Example**

The following example computes the per-second rate of change of a sensor reading.
Note that the third row drops from `110` to `105`, so its derivative is clamped to `0`.

```sql title="Query"
CREATE TABLE sensor_readings
(
    `sensor_id` UInt32,
    `ts`        DateTime,
    `reading`   Float64
)
ENGINE = MemoryStore;

INSERT INTO sensor_readings VALUES
    (1, '2024-01-01 00:00:00', 100),
    (1, '2024-01-01 00:00:10', 110),
    (1, '2024-01-01 00:00:20', 105),
    (1, '2024-01-01 00:00:30', 130);
```

```sql title="Query"
SELECT
    ts,
    reading,
    nonNegativeDerivative(reading, ts) OVER (ORDER BY ts ASC) AS deriv_per_second
FROM sensor_readings
ORDER BY ts ASC;
```

```response title="Response"
   ┌──────────────────ts─┬─reading─┬─deriv_per_second─┐
1. │ 2024-01-01 00:00:00 │     100 │                0 │
2. │ 2024-01-01 00:00:10 │     110 │                1 │
3. │ 2024-01-01 00:00:20 │     105 │                0 │
4. │ 2024-01-01 00:00:30 │     130 │              2.5 │
   └─────────────────────┴─────────┴──────────────────┘
```"#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_NOTEMPTY_4D495F50: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns 1 when the input contains at least one byte or element, otherwise 0. Accepts String, FixedString, Array, and Map values."#,
    syntax: r#"is_not_empty(arr)"#,
    arguments: r#"- `arr` — Input string, fixed string, array, or map."#,
    parameters: r#""#,
    returned_value: r#"Returns `1` for a non-empty array or `0` for an empty array [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT is_not_empty([1,2]);
```

```response title=Response
1
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_NOTIN_F3B45B74: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns NULL when x is NULL. Otherwise compares x with the non-NULL elements of the set."#,
    syntax: r#"is_not_in(x, set)"#,
    arguments: r#"- `x` — The value to check. - `set` — The set of values."#,
    parameters: r#""#,
    returned_value: r#"Returns 1 if the set contains no matching value, 0 if it contains a match, and NULL if x is NULL."#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT is_not_in(4, (1, 2, 3))
```

```response title=Response
1
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Comparison"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_NOW_97BC592B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the current date and time at the moment of query analysis. The function is a constant expression.
"#,
    syntax: r#"now([timezone])"#,
    arguments: r#"- `timezone` — Optional. Timezone name for the returned value. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the current date and time. [`DateTime`](/reference/data-types/datetime)"#,
    examples: r#"**Query without timezone**

```sql title=Query
SELECT now()
```

```response title=Response
┌───────────────now()─┐
│ 2020-10-17 07:42:09 │
└─────────────────────┘
```

**Query with specified timezone**

```sql title=Query
SELECT now('Asia/Istanbul')
```

```response title=Response
┌─now('Asia/Istanbul')─┐
│  2020-10-17 10:42:23 │
└──────────────────────┘
```

**SQL standard syntax without parentheses**

```sql title=Query
SELECT NOW, CURRENT_TIMESTAMP
```

```response title=Response
┌─────────────────NOW─┬───CURRENT_TIMESTAMP─┐
│ 2020-10-17 07:42:19 │ 2020-10-17 07:42:19 │
└─────────────────────┴─────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_NOW64_C4F0FBB2: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the current date and time with sub-second precision at the moment of query analysis. The function is a constant expression.
"#,
    syntax: r#"now64([scale[, timezone]])"#,
    arguments: r#"- `scale` — Optional. Tick size (precision): 10^-precision seconds. Valid range: [0 : 9]. Typically, are used - 3 (default) (milliseconds), 6 (microseconds), 9 (nanoseconds). [`UInt8`](/reference/data-types/int-uint)
- `timezone` — Optional. Timezone name for the returned value. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns current date and time with sub-second precision. [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Query with default and custom precision**

```sql title=Query
SELECT now64(), now64(9, 'Asia/Istanbul')
```

```response title=Response
┌─────────────────now64()─┬─────now64(9, 'Asia/Istanbul')─┐
│ 2022-08-21 19:34:26.196 │ 2022-08-21 22:34:26.196542766 │
└─────────────────────────┴───────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_NTH_VALUE_D2FDB880: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the first non-NULL value evaluated against the nth row (offset) in its ordered frame.

**Syntax**

```sql
nth_value (x, offset)
  OVER ([[PARTITION BY grouping_column] [ORDER BY sorting_column]
        [ROWS, RANGE, or GROUPS expression_to_bound_rows_withing_the_group]] | [window_name])
FROM table_name
WINDOW window_name as ([[PARTITION BY grouping_column] [ORDER BY sorting_column])
```

For more detail on window function syntax see: [Window Functions - Syntax](/reference/functions/window-functions/index#syntax).

**Parameters**

- `x` — Column name.
- `offset` — nth row to evaluate current row against.

**Returned value**

- The first non-NULL value evaluated against the nth row (offset) in its ordered frame.

**Example**

In this example the `nth-value` function is used to find the third-highest salary from a fictional dataset of salaries of Premier League football players.

```sql title="Query"
DROP TABLE IF EXISTS salaries;
CREATE TABLE salaries
(
    `team` String,
    `player` String,
    `salary` UInt32,
    `position` String
)
Engine = MemoryStore;

INSERT INTO salaries FORMAT sql_values
    ('Port Elizabeth Barbarians', 'Gary Chen', 195000, 'F'),
    ('New Coreystad Archdukes', 'Charles Juarez', 190000, 'F'),
    ('Port Elizabeth Barbarians', 'Michael Stanley', 100000, 'D'),
    ('New Coreystad Archdukes', 'Scott Harrison', 180000, 'D'),
    ('Port Elizabeth Barbarians', 'Robert George', 195000, 'M'),
    ('South Hampton Seagulls', 'Douglas Benson', 150000, 'M'),
    ('South Hampton Seagulls', 'James Henderson', 140000, 'M');
```

```sql title="Query"
SELECT player, salary, nth_value(player,3) OVER(ORDER BY salary DESC) AS third_highest_salary FROM salaries;
```

```response title="Response"
   ┌─player──────────┬─salary─┬─third_highest_salary─┐
1. │ Gary Chen       │ 195000 │                      │
2. │ Robert George   │ 195000 │                      │
3. │ Charles Juarez  │ 190000 │ Charles Juarez       │
4. │ Scott Harrison  │ 180000 │ Charles Juarez       │
5. │ Douglas Benson  │ 150000 │ Charles Juarez       │
6. │ James Henderson │ 140000 │ Charles Juarez       │
7. │ Michael Stanley │ 100000 │ Charles Juarez       │
   └─────────────────┴────────┴──────────────────────┘
```"#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_NTILE_06B28BA4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Divides the ordered rows within a partition into a specified number of buckets (groups) of as equal a size as possible, and returns the bucket number that the current row belongs to. Buckets are numbered starting from 1. For each partition, the rows are assigned to buckets in order: if the number of rows is not divisible by the number of buckets, the earlier buckets receive one more row than the later ones.

**Syntax**

```sql
ntile (buckets)
  OVER ([[PARTITION BY grouping_column] [ORDER BY sorting_column]
        ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING] | [window_name])
FROM table_name
WINDOW window_name as ([PARTITION BY grouping_column] [ORDER BY sorting_column] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
```

The argument `buckets` must be a constant positive integer.

An `ORDER BY` clause is required. The window frame must be the whole partition (`ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING`), which is also the default frame used when none is specified explicitly.

For more detail on window function syntax see: [Window Functions - Syntax](/reference/functions/window-functions/index#syntax).

**Returned value**

- The bucket number of the current row within its partition. [UInt64](/reference/data-types/int-uint).

**Example**

The following example divides the players into four buckets ordered by descending salary.

```sql title="Query"
CREATE TABLE salaries
(
    `team` String,
    `player` String,
    `salary` UInt32,
    `position` String
)
Engine = MemoryStore;

INSERT INTO salaries FORMAT sql_values
    ('Port Elizabeth Barbarians', 'Gary Chen', 195000, 'F'),
    ('New Coreystad Archdukes', 'Charles Juarez', 190000, 'F'),
    ('Port Elizabeth Barbarians', 'Michael Stanley', 150000, 'D'),
    ('New Coreystad Archdukes', 'Scott Harrison', 150000, 'D'),
    ('Port Elizabeth Barbarians', 'Robert George', 195000, 'M'),
    ('South Hampton Seagulls', 'Douglas Benson', 150000, 'M'),
    ('South Hampton Seagulls', 'James Henderson', 140000, 'M');
```

```sql title="Query"
SELECT player, salary,
       ntile(4) OVER (ORDER BY salary DESC, player ASC) AS bucket
FROM salaries;
```

```response title="Response"
   ┌─player──────────┬─salary─┬─bucket─┐
1. │ Gary Chen       │ 195000 │      1 │
2. │ Robert George   │ 195000 │      1 │
3. │ Charles Juarez  │ 190000 │      2 │
4. │ Douglas Benson  │ 150000 │      2 │
5. │ Michael Stanley │ 150000 │      3 │
6. │ Scott Harrison  │ 150000 │      3 │
7. │ James Henderson │ 140000 │      4 │
   └─────────────────┴────────┴────────┘
```

Here there are seven rows and four buckets, so the first three buckets contain two rows each and the last bucket contains a single row."#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_NULLIF_F7C5CBDD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns `NULL` if both arguments are equal.
"#,
    syntax: r#"nullIf(x, y)"#,
    arguments: r#"- `x` — The first value. [`Any`](/reference/data-types)
- `y` — The second value. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns `NULL` if both arguments are equal, otherwise returns the first argument. [`NULL`](/reference/syntax#null) or [`Nullable(x)`](/reference/data-types/nullable)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT nullIf(1, 1), nullIf(1, 2);
```

```response title=Response
┌─nullIf(1, 1)─┬─nullIf(1, 2)─┐
│         ᴺᵁᴸᴸ │            1 │
└──────────────┴──────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Null"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_PARSEDATETIMEBESTEFFORT_C99C8617: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a date and time in the String representation to DateTime data type.
The function parses [ISO 8601](https://www.iso.org/iso-8601-date-and-time-format.html), [RFC 1123 - 5.2.14 RFC-822](https://datatracker.ietf.org/doc/html/rfc822) Date and Time Specification, numeric and textual date and time formats.

Supported non-standard formats:
- A string containing 9..10 digit unix timestamp.
- A string with a date and a time component: `YYYYMMDDhhmmss`, `DD/MM/YYYY hh:mm:ss`, `DD-MM-YY hh:mm`, `YYYY-MM-DD hh:mm:ss`, etc.
- A string with a date, but no time component: `YYYY`, `YYYYMM`, `YYYY*MM`, `DD/MM/YYYY`, `DD-MM-YY` etc.
- A string with a day and time: `DD`, `DD hh`, `DD hh:mm`. In this case `MM` is substituted by `01`.
- A string that includes the date and time along with time zone offset information: `YYYY-MM-DD hh:mm:ss ±h:mm`, etc.
- A syslog timestamp: `Mmm dd hh:mm:ss`. For example, `Jun  9 14:20:32`.

For all of the formats with separator the function parses months names expressed by their full name or by the first three letters of a month name.
If the year is not specified, it is considered to be equal to the current year.
"#,
    syntax: r#"parse_datetime_auto(time_string[, time_zone])"#,
    arguments: r#"- `time_string` — String containing a date and time to convert. [`String`](/reference/data-types/string)
- `time_zone` — Optional. Time zone according to which `time_string` is parsed. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns `time_string` as a `DateTime`. [`DateTime`](/reference/data-types/datetime)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT parse_datetime_auto('23/10/2025 12:12:57') AS parse_datetime_auto
```

```response title=Response
┌─parse_datetime_auto─┐
│     2025-10-23 12:12:57 │
└─────────────────────────┘
```

**With timezone**

```sql title=Query
SELECT parse_datetime_auto('Sat, 18 Aug 2025 07:22:16 GMT', 'Asia/Istanbul') AS parse_datetime_auto
```

```response title=Response
┌─parse_datetime_auto─┐
│     2025-08-18 10:22:16 │
└─────────────────────────┘
```

**Unix timestamp**

```sql title=Query
SELECT parse_datetime_auto('1735689600') AS parse_datetime_auto
```

```response title=Response
┌─parse_datetime_auto─┐
│     2025-01-01 00:00:00 │
└─────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_PARSEDATETIMEBESTEFFORTORNULL_D7BA9232: FunctionDocumentation =
    FunctionDocumentation {
        description: r#"
The same as [`parse_datetime_auto`](#parse_datetime_auto) except that it returns `NULL` when it encounters a date format that cannot be processed.
The function parses [ISO 8601](https://en.wikipedia.org/wiki/ISO_8601), [RFC 1123 - 5.2.14 RFC-822 Date and Time Specification](https://tools.ietf.org/html/rfc1123#page-55), numeric and textual date and time formats.

Supported non-standard formats:
- A string containing 9..10 digit unix timestamp.
- A string with a date and a time component: `YYYYMMDDhhmmss`, `DD/MM/YYYY hh:mm:ss`, `DD-MM-YY hh:mm`, `YYYY-MM-DD hh:mm:ss`, etc.
- A string with a date, but no time component: `YYYY`, `YYYYMM`, `YYYY*MM`, `DD/MM/YYYY`, `DD-MM-YY` etc.
- A string with a day and time: `DD`, `DD hh`, `DD hh:mm`. In this case `MM` is substituted by `01`.
- A string that includes the date and time along with time zone offset information: `YYYY-MM-DD hh:mm:ss ±h:mm`, etc.
- A syslog timestamp: `Mmm dd hh:mm:ss`. For example, `Jun  9 14:20:32`.

For all of the formats with separator the function parses months names expressed by their full name or by the first three letters of a month name.
If the year is not specified, it is considered to be equal to the current year.
"#,
        syntax: r#"parse_datetime_auto_or_null(time_string[, time_zone])"#,
        arguments: r#"- `time_string` — String containing a date and time to convert. [`String`](/reference/data-types/string)
- `time_zone` — Optional. Time zone according to which `time_string` is parsed. [`String`](/reference/data-types/string)"#,
        parameters: r#""#,
        returned_value: r#"Returns `time_string` as a DateTime, or `NULL` if the input cannot be parsed. [`DateTime`](/reference/data-types/datetime) or [`NULL`](/reference/syntax#null)"#,
        examples: r#"**Usage example**

```sql title=Query
SELECT parse_datetime_auto_or_null('23/10/2025 12:12:57') AS valid,
       parse_datetime_auto_or_null('invalid') AS invalid
```

```response title=Response
┌─valid───────────────┬─invalid─┐
│ 2025-10-23 12:12:57 │    ᴺᵁᴸᴸ │
└─────────────────────┴─────────┘
```
"#,
        introduced_in: r#"1.1.0"#,
        categories: r#"Type Conversion"#,
        deterministic: Some(true),
        higher_order: Some(false),
    };

pub static DOC_PARSEDATETIMEBESTEFFORTORZERO_0D355B50: FunctionDocumentation =
    FunctionDocumentation {
        description: r#"
Same as [`parse_datetime_auto`](#parse_datetime_auto) except that it returns a zero date or a zero date time when it encounters a date format that cannot be processed.
The function parses [ISO 8601](https://en.wikipedia.org/wiki/ISO_8601), [RFC 1123 - 5.2.14 RFC-822 Date and Time Specification](https://tools.ietf.org/html/rfc1123#page-55), numeric and textual date and time formats.

Supported non-standard formats:
- A string containing 9..10 digit unix timestamp.
- A string with a date and a time component: `YYYYMMDDhhmmss`, `DD/MM/YYYY hh:mm:ss`, `DD-MM-YY hh:mm`, `YYYY-MM-DD hh:mm:ss`, etc.
- A string with a date, but no time component: `YYYY`, `YYYYMM`, `YYYY*MM`, `DD/MM/YYYY`, `DD-MM-YY` etc.
- A string with a day and time: `DD`, `DD hh`, `DD hh:mm`. In this case `MM` is substituted by `01`.
- A string that includes the date and time along with time zone offset information: `YYYY-MM-DD hh:mm:ss ±h:mm`, etc.
- A syslog timestamp: `Mmm dd hh:mm:ss`. For example, `Jun  9 14:20:32`.

For all of the formats with separator the function parses months names expressed by their full name or by the first three letters of a month name.
If the year is not specified, it is considered to be equal to the current year.
"#,
        syntax: r#"parse_datetime_auto_or_zero(time_string[, time_zone])"#,
        arguments: r#"- `time_string` — String containing a date and time to convert. [`String`](/reference/data-types/string)
- `time_zone` — Optional. Time zone according to which `time_string` is parsed. [`String`](/reference/data-types/string)"#,
        parameters: r#""#,
        returned_value: r#"Returns `time_string` as a `DateTime`, or zero date/datetime (`1970-01-01` or `1970-01-01 00:00:00`) if the input cannot be parsed. [`DateTime`](/reference/data-types/datetime)"#,
        examples: r#"**Usage example**

```sql title=Query
SELECT parse_datetime_auto_or_zero('23/10/2025 12:12:57') AS valid,
       parse_datetime_auto_or_zero('invalid') AS invalid
```

```response title=Response
┌─valid───────────────┬─invalid─────────────┐
│ 2025-10-23 12:12:57 │ 1970-01-01 00:00:00 │
└─────────────────────┴─────────────────────┘
```
"#,
        introduced_in: r#"1.1.0"#,
        categories: r#"Type Conversion"#,
        deterministic: Some(true),
        higher_order: Some(false),
    };

pub static DOC_PARSEDATETIMEBESTEFFORTUS_A417E537: FunctionDocumentation = FunctionDocumentation {
    description: r#"
This function behaves like [`parse_datetime_auto`](#parse_datetime_auto) for ISO date formats, e.g. `YYYY-MM-DD hh:mm:ss`, and other date formats where the month and date components can be unambiguously extracted, e.g. `YYYYMMDDhhmmss`, `YYYY-MM`, `DD hh`, or `YYYY-MM-DD hh:mm:ss ±h:mm`.
If the month and the date components cannot be unambiguously extracted, e.g. `MM/DD/YYYY`, `MM-DD-YYYY`, or `MM-DD-YY`, it prefers the US date format instead of `DD/MM/YYYY`, `DD-MM-YYYY`, or `DD-MM-YY`.
As an exception to the previous statement, if the month is bigger than 12 and smaller or equal than 31, this function falls back to the behavior of [`parse_datetime_auto`](#parse_datetime_auto), e.g. `15/08/2020` is parsed as `2020-08-15`.
"#,
    syntax: r#"parse_datetime_auto_us(time_string[, time_zone])"#,
    arguments: r#"- `time_string` — String containing a date and time to convert. [`String`](/reference/data-types/string)
- `time_zone` — Optional. Time zone according to which `time_string` is parsed. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns `time_string` as a `DateTime` using US date format preference for ambiguous cases. [`DateTime`](/reference/data-types/datetime)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT parse_datetime_auto_us('02/10/2025') AS us_format,
       parse_datetime_auto_us('15/08/2025') AS fallback_to_standard
```

```response title=Response
┌─us_format───────────┬─fallback_to_standard─┐
│ 2025-02-10 00:00:00 │  2025-08-15 00:00:00 │
└─────────────────────┴──────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_PARSEDATETIMEBESTEFFORTUSORNULL_33A3F96C: FunctionDocumentation =
    FunctionDocumentation {
        description: r#"
Same as [`parse_datetime_auto_us`](#parse_datetime_auto_us) function except that it returns `NULL` when it encounters a date format that cannot be processed.

This function behaves like [`parse_datetime_auto`](#parse_datetime_auto) for ISO date formats, but prefers the US date format for ambiguous cases, with `NULL` return on parsing errors.
"#,
        syntax: r#"parse_datetime_auto_us_or_null(time_string[, time_zone])"#,
        arguments: r#"- `time_string` — String containing a date and time to convert. [`String`](/reference/data-types/string)
- `time_zone` — Optional. Time zone according to which `time_string` is parsed. [`String`](/reference/data-types/string)"#,
        parameters: r#""#,
        returned_value: r#"Returns `time_string` as a DateTime using US format preference, or `NULL` if the input cannot be parsed. [`DateTime`](/reference/data-types/datetime) or [`NULL`](/reference/syntax#null)"#,
        examples: r#"**Usage example**

```sql title=Query
SELECT parse_datetime_auto_us_or_null('02/10/2025') AS valid_us,
       parse_datetime_auto_us_or_null('invalid') AS invalid
```

```response title=Response
┌─valid_us────────────┬─invalid─┐
│ 2025-02-10 00:00:00 │    ᴺᵁᴸᴸ │
└─────────────────────┴─────────┘
```
"#,
        introduced_in: r#"1.1.0"#,
        categories: r#"Type Conversion"#,
        deterministic: Some(true),
        higher_order: Some(false),
    };

pub static DOC_PARSEDATETIMEBESTEFFORTUSORZERO_9513486A: FunctionDocumentation =
    FunctionDocumentation {
        description: r#"
Same as [`parse_datetime_auto_us`](#parse_datetime_auto_us) function except that it returns zero date (`1970-01-01`) or zero date with time (`1970-01-01 00:00:00`) when it encounters a date format that cannot be processed.

This function behaves like [`parse_datetime_auto`](#parse_datetime_auto) for ISO date formats, but prefers the US date format for ambiguous cases, with zero return on parsing errors.
"#,
        syntax: r#"parse_datetime_auto_us_or_zero(time_string[, time_zone])"#,
        arguments: r#"- `time_string` — String containing a date and time to convert. [`String`](/reference/data-types/string)
- `time_zone` — Optional. Time zone according to which `time_string` is parsed. [`String`](/reference/data-types/string)"#,
        parameters: r#""#,
        returned_value: r#"Returns `time_string` as a `DateTime` using US format preference, or zero date/datetime (`1970-01-01` or `1970-01-01 00:00:00`) if the input cannot be parsed. [`DateTime`](/reference/data-types/datetime)"#,
        examples: r#"**Usage example**

```sql title=Query
SELECT parse_datetime_auto_us_or_zero('02/10/2025') AS valid_us,
       parse_datetime_auto_us_or_zero('invalid') AS invalid
```

```response title=Response
┌─valid_us────────────┬─invalid─────────────┐
│ 2025-02-10 00:00:00 │ 1970-01-01 00:00:00 │
└─────────────────────┴─────────────────────┘
```
"#,
        introduced_in: r#"1.1.0"#,
        categories: r#"Type Conversion"#,
        deterministic: Some(true),
        higher_order: Some(false),
    };

pub static DOC_PERCENT_RANK_AD85DCAB: FunctionDocumentation = FunctionDocumentation {
    description: r#""#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#""#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_PERCENTRANK_3D229863: FunctionDocumentation = FunctionDocumentation {
    description: r#"
returns the relative rank (i.e. percentile) of rows within a window partition.

**Syntax**

Alias: `percentRank` (case-sensitive)

```sql
percent_rank ()
  OVER ([[PARTITION BY grouping_column] [ORDER BY sorting_column]
        [RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]] | [window_name])
FROM table_name
WINDOW window_name as ([PARTITION BY grouping_column] [ORDER BY sorting_column] RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
```

The default and required window frame definition is `RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING`.

For more detail on window function syntax see: [Window Functions - Syntax](/reference/functions/window-functions/index#syntax).

**Example**

```sql title="Query"
CREATE TABLE salaries
(
    `team` String,
    `player` String,
    `salary` UInt32,
    `position` String
)
Engine = MemoryStore;

INSERT INTO salaries FORMAT sql_values
    ('Port Elizabeth Barbarians', 'Gary Chen', 195000, 'F'),
    ('New Coreystad Archdukes', 'Charles Juarez', 190000, 'F'),
    ('Port Elizabeth Barbarians', 'Michael Stanley', 150000, 'D'),
    ('New Coreystad Archdukes', 'Scott Harrison', 150000, 'D'),
    ('Port Elizabeth Barbarians', 'Robert George', 195000, 'M'),
    ('South Hampton Seagulls', 'Douglas Benson', 150000, 'M'),
    ('South Hampton Seagulls', 'James Henderson', 140000, 'M');
```

```sql title="Query"
SELECT player, salary,
       percent_rank() OVER (ORDER BY salary DESC) AS percent_rank
FROM salaries;
```

```response title="Response"

   ┌─player──────────┬─salary─┬───────percent_rank─┐
1. │ Gary Chen       │ 195000 │                  0 │
2. │ Robert George   │ 195000 │                  0 │
3. │ Charles Juarez  │ 190000 │ 0.3333333333333333 │
4. │ Michael Stanley │ 150000 │                0.5 │
5. │ Scott Harrison  │ 150000 │                0.5 │
6. │ Douglas Benson  │ 150000 │                0.5 │
7. │ James Henderson │ 140000 │                  1 │
   └─────────────────┴────────┴────────────────────┘

```"#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_PI_72AB8AF5: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns pi (π)."#,
    syntax: r#"pi()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Returns pi [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT pi();
```

```response title=Response
3.141592653589793
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_POSITION_4757FE07: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the position (in bytes, starting at 1) of a substring `needle` in a string `haystack`.

If substring `needle` is empty, these rules apply:
- if no `start_pos` was specified: return `1`
- if `start_pos = 0`: return `1`
- if `start_pos >= 1` and `start_pos <= length(haystack) + 1`: return `start_pos`
- otherwise: return `0`

The same rules also apply to functions [`locate`](#locate), [`position_case_insensitive`](#position_case_insensitive), [`position_utf8`](#position_utf8) and [`positionCaseInsensitiveUTF8`](#positionCaseInsensitiveUTF8).
"#,
    syntax: r#"position(haystack, needle[, start_pos])"#,
    arguments: r#"- `haystack` — String in which the search is performed. [`String`](/reference/data-types/string) or [`Enum`](/reference/data-types/enum)
- `needle` — Substring to be searched. [`String`](/reference/data-types/string)
- `start_pos` — Position (1-based) in `haystack` at which the search starts. Optional. [`UInt`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns starting position in bytes and counting from 1, if the substring was found, otherwise `0`, if the substring was not found. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT position('Hello, world!', '!')
```

```response title=Response
┌─position('Hello, world!', '!')─┐
│                             13 │
└────────────────────────────────┘
```

**With start_pos argument**

```sql title=Query
SELECT position('Hello, world!', 'o', 1), position('Hello, world!', 'o', 7)
```

```response title=Response
┌─position('Hello, world!', 'o', 1)─┬─position('Hello, world!', 'o', 7)─┐
│                                 5 │                                 9 │
└───────────────────────────────────┴───────────────────────────────────┘
```

**Needle IN haystack syntax**

```sql title=Query
SELECT 6 = position('/' IN s) FROM (SELECT 'Hello/World' AS s)
```

```response title=Response
┌─equals(6, position(s, '/'))─┐
│                           1 │
└─────────────────────────────┘
```

**Empty needle substring**

```sql title=Query
SELECT position('abc', ''), position('abc', '', 0), position('abc', '', 1), position('abc', '', 2), position('abc', '', 3), position('abc', '', 4), position('abc', '', 5)
```

```response title=Response
┌─position('abc', '')─┬─position('abc', '', 0)─┬─position('abc', '', 1)─┬─position('abc', '', 2)─┬─position('abc', '', 3)─┬─position('abc', '', 4)─┬─position('abc', '', 5)─┐
│                   1 │                      1 │                      1 │                      2 │                      3 │                      4 │                      0 │
└─────────────────────┴────────────────────────┴────────────────────────┴────────────────────────┴────────────────────────┴────────────────────────┴────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String Search"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_POSITIONCASEINSENSITIVE_1A9908D4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`position`](#position) but case-insensitive.
"#,
    syntax: r#"position_case_insensitive(haystack, needle[, start_pos])"#,
    arguments: r#"- `haystack` — String in which the search is performed. [`String`](/reference/data-types/string) or [`Enum`](/reference/data-types/enum)
- `needle` — Substring to be searched. [`String`](/reference/data-types/string)
- `start_pos` — Optional. Position (1-based) in `haystack` at which the search starts. [`UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns starting position in bytes and counting from 1, if the substring was found, otherwise `0`, if the substring was not found. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Case insensitive search**

```sql title=Query
SELECT position_case_insensitive('Hello, world!', 'hello')
```

```response title=Response
┌─position_case_insensitive('Hello, world!', 'hello')─┐
│                                                 1 │
└───────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String Search"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_POSITIONUTF8_46EE72CA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`position`](#position) but assumes `haystack` and `needle` are UTF-8 encoded strings.
"#,
    syntax: r#"position_utf8(haystack, needle[, start_pos])"#,
    arguments: r#"- `haystack` — String in which the search is performed. [`String`](/reference/data-types/string) or [`Enum`](/reference/data-types/enum)
- `needle` — Substring to be searched. [`String`](/reference/data-types/string)
- `start_pos` — Optional. Position (1-based) in `haystack` at which the search starts. [`UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns starting position in bytes and counting from 1, if the substring was found, otherwise `0`, if the substring was not found. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**UTF-8 character counting**

```sql title=Query
SELECT position_utf8('Motörhead', 'r')
```

```response title=Response
┌─position('Motörhead', 'r')─┐
│                          5 │
└────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String Search"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_POW_30D7E049: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns x raised to the power of y."#,
    syntax: r#"pow(x, y)"#,
    arguments: r#"- `x` — The base. [`(U)Int8/16/32/64`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`BFloat16`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)
- `y` — The exponent. [`(U)Int8/16/32/64`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`BFloat16`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns x^y [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT pow(2, 3);
```

```response title=Response
8
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_PRINTF_AFA0FF8B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
The `printf` function formats the given string with the values (strings, integers, floating-points etc.) listed in the arguments, similar to printf function in C++.
The format string can contain format specifiers starting with `%` character.
Anything not contained in `%` and the following format specifier is considered literal text and copied verbatim into the output.
Literal `%` character can be escaped by `%%`.
The format string can be either a constant or a column expression, allowing different format patterns per row."#,
    syntax: r#"printf(format[, sub1, sub2, ...])"#,
    arguments: r#"- `format` — The format string with `%` specifiers. [`String`](/reference/data-types/string)
- `sub1, sub2, ...` — Optional. Zero or more values to substitute into the format string. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns a formatted string. [`String`](/reference/data-types/string)"#,
    examples: r#"**C++-style formatting**

```sql title=Query
SELECT printf('%%%s %s %d', 'Hello', 'World', 2024);
```

```response title=Response
┌─printf('%%%s %s %d', 'Hello', 'World', 2024)─┐
│ %Hello World 2024                            │
└──────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"24.8.0"#,
    categories: r#"String Replacement"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_QUANTILE_2494662B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes an approximate [`quantile`](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence.

This function applies [reservoir sampling](https://en.wikipedia.org/wiki/Reservoir_sampling) with a reservoir size up to 8192 and a random number generator for sampling.
The result is non-deterministic.
To get an exact quantile, use the [`quantileExact`](/reference/functions/aggregate-functions/quantileExact#quantileExact) function.

When using multiple `quantile*` functions with different levels in a query, the internal states are not combined (that is, the query works less efficiently than it could).
In this case, use the [`quantiles`](/reference/functions/aggregate-functions/quantiles#quantiles) function.

Note that for an empty numeric sequence, `quantile` will return NaN, but its `quantile*` variants will return either NaN or a default value for the sequence type, depending on the variant.
"#,
    syntax: r#"quantile(level)(expr)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date`, `DateTime` or `DateTime64`. [`(U)Int*`](/reference/data-types/int-uint) or [`Int128`](/reference/data-types/int-uint) or [`UInt128`](/reference/data-types/int-uint) or [`Int256`](/reference/data-types/int-uint) or [`UInt256`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#"- `level` — Optional. Level of quantile. Constant floating-point number from 0 to 1. We recommend using a `level` value in the range of `[0.01, 0.99]`. Default value: 0.5. At `level=0.5` the function calculates median. [`Float`](/reference/data-types/float)"#,
    returned_value: r#"Approximate quantile of the specified level. Numeric arguments produce `Float64`, while `Decimal`, `Date`, `DateTime` and `DateTime64` arguments keep their input format. [`Float64`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Computing quantile**

```sql title=Query
CREATE TABLE t (val UInt32) ENGINE = MemoryStore;
INSERT INTO t VALUES (1), (1), (2), (3);

SELECT quantile(val) FROM t;
```

```response title=Response
┌─quantile(val)─┐
│           1.5 │
└───────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILEDETERMINISTIC_070889DA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes an approximate [quantile](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence.

This function applies [reservoir sampling](https://en.wikipedia.org/wiki/Reservoir_sampling) with a reservoir size up to 8192 and deterministic algorithm of sampling.
The result is deterministic.
To get an exact quantile, use the [`quantileExact`](/reference/functions/aggregate-functions/quantileExact#quantileExact) function.

When using multiple `quantile*` functions with different levels in a query, the internal states are not combined (that is, the query works less efficiently than it could).
In this case, use the [`quantiles`](/reference/functions/aggregate-functions/quantiles#quantiles) function.
"#,
    syntax: r#"quantileDeterministic(level)(expr, determinator)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date` or `DateTime`. [`(U)Int*`](/reference/data-types/int-uint) or [`Int128`](/reference/data-types/int-uint) or [`UInt128`](/reference/data-types/int-uint) or [`Int256`](/reference/data-types/int-uint) or [`UInt256`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)
- `determinator` — Number whose hash is used instead of a random number generator in the reservoir sampling algorithm to make the result of sampling deterministic. As a determinator you can use any deterministic positive number, for example, a user id or an event id. If the same determinator value occurs too often, the function works incorrectly. [`UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#"- `level` — Optional. Level of quantile. Constant floating-point number from 0 to 1. We recommend using a `level` value in the range of `[0.01, 0.99]`. Default value: 0.5. At `level=0.5` the function calculates median. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Returns an approximate quantile of the specified level. [`Float64`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    examples: r#"**Computing deterministic quantile**

```sql title=Query
CREATE TABLE t (val UInt32) ENGINE = MemoryStore;
INSERT INTO t VALUES (1), (1), (2), (3);

SELECT quantileDeterministic(val, 1) FROM t;
```

```response title=Response
┌─quantileDeterministic(val, 1)─┐
│                           1.5 │
└───────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILEEXACT_2CCBC8A9: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Exactly computes the [quantile](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence.

To get exact value, all the passed values are combined into an array, which is then partially sorted.
Therefore, the function consumes `O(n)` memory, where `n` is a number of values that were passed.
However, for a small number of values, the function is very effective.

When using multiple `quantile*` functions with different levels in a query, the internal states are not combined (that is, the query works less efficiently than it could).
In this case, use the [`quantiles`](/reference/functions/aggregate-functions/quantiles#quantiles) function.
"#,
    syntax: r#"quantileExact(level)(expr)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date`, `DateTime` or `DateTime64`. [`(U)Int*`](/reference/data-types/int-uint) or [`Int128`](/reference/data-types/int-uint) or [`UInt128`](/reference/data-types/int-uint) or [`Int256`](/reference/data-types/int-uint) or [`UInt256`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#"- `level` — Optional. Level of quantile. Constant floating-point number from 0 to 1. We recommend using a `level` value in the range of `[0.01, 0.99]`. Default value: 0.5. At `level=0.5` the function calculates median. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Quantile of the specified level. For numeric data types the output format will be the same as the input format. [`(U)Int*`](/reference/data-types/int-uint) or [`Int128`](/reference/data-types/int-uint) or [`UInt128`](/reference/data-types/int-uint) or [`Int256`](/reference/data-types/int-uint) or [`UInt256`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Computing exact quantile**

```sql title=Query
SELECT quantileExact(number) FROM numbers(10);
```

```response title=Response
┌─quantileExact(number)─┐
│                     5 │
└───────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILEEXACTWEIGHTED_2FE5D8B6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Exactly computes the [quantile](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence, taking into account the weight of each element.

To get the exact value, all the passed values are combined into an array, which is then partially sorted.
Each value is counted with its weight, as if it is present `weight` times.
A hash table is used in the algorithm.
Because of this, if the passed values are frequently repeated, the function consumes less RAM than [`quantileExact`](/reference/functions/aggregate-functions/quantileExact#quantileExact).
You can use this function instead of `quantileExact` and specify the weight 1.

When using multiple `quantile*` functions with different levels in a query, the internal states are not combined (that is, the query works less efficiently than it could).
In this case, use the [quantiles](/reference/functions/aggregate-functions/quantiles#quantiles) function.
"#,
    syntax: r#"quantileExactWeighted(level)(expr, weight)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date`, `DateTime` or `DateTime64`. [`(U)Int*`](/reference/data-types/int-uint) or [`Int128`](/reference/data-types/int-uint) or [`UInt128`](/reference/data-types/int-uint) or [`Int256`](/reference/data-types/int-uint) or [`UInt256`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `weight` — Column with weights of sequence members. Weight is a number of value occurrences. [`UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#"- `level` — Optional. Level of quantile. Constant floating-point number from 0 to 1. We recommend using a `level` value in the range of `[0.01, 0.99]`. Default value: 0.5. At `level=0.5` the function calculates median. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Quantile of the specified level. For numeric data types the output format matches the input format. [`(U)Int*`](/reference/data-types/int-uint) or [`Int128`](/reference/data-types/int-uint) or [`UInt128`](/reference/data-types/int-uint) or [`Int256`](/reference/data-types/int-uint) or [`UInt256`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Computing exact weighted quantile**

```sql title=Query
CREATE TABLE t (
    n Int32,
    val Int32
) ENGINE = MemoryStore;

-- Insert the sample data
INSERT INTO t VALUES
(0, 3),
(1, 2),
(2, 1),
(5, 4);

SELECT quantileExactWeighted(n, val) FROM t;
```

```response title=Response
┌─quantileExactWeighted(n, val)─┐
│                             1 │
└───────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILES_6ED55BC8: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes multiple approximate [quantiles](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence at different levels simultaneously.

This function applies [reservoir sampling](https://en.wikipedia.org/wiki/Reservoir_sampling) with a reservoir size up to 8192 and a random number generator for sampling.
The result is non-deterministic.

Using `quantiles` is more efficient than calling multiple individual `quantile` functions when you need multiple quantile values, as all quantiles are calculated in a single pass through the data.
"#,
    syntax: r#"quantiles(level1, level2, ...)(expr)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date`, `DateTime` or `DateTime64`. [`(U)Int*`](/reference/data-types/int-uint) or [`Int128`](/reference/data-types/int-uint) or [`UInt128`](/reference/data-types/int-uint) or [`Int256`](/reference/data-types/int-uint) or [`UInt256`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#"- `level` — Levels of quantiles. One or more constant floating-point numbers from 0 to 1. We recommend using `level` values in the range of `[0.01, 0.99]`. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Array of approximate quantiles of the specified levels in the same order as the levels were specified. Numeric arguments produce `Float64`, while `Decimal`, `Date`, `DateTime` and `DateTime64` arguments keep their input format. [`Array(Float64)`](/reference/data-types/array) or [`Array(Decimal*)`](/reference/data-types/array) or [`Array(Date)`](/reference/data-types/array) or [`Array(DateTime)`](/reference/data-types/array) or [`Array(DateTime64)`](/reference/data-types/array)"#,
    examples: r#"**Computing multiple quantiles efficiently**

```sql title=Query
CREATE TABLE t (val UInt32) ENGINE = MemoryStore;
INSERT INTO t VALUES (1), (1), (2), (3), (4), (5), (6), (7), (8), (9), (10);

SELECT quantiles(0.25, 0.5, 0.75, 0.9)(val) FROM t;
```

```response title=Response
┌─quantiles(0.25, 0.5, 0.75, 0.9)(val)─┐
│ [3, 5.5, 8, 9.5]                     │
└──────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILESDETERMINISTIC_77641A16: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes multiple approximate [quantiles](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence at different levels simultaneously, using deterministic reservoir sampling.

This function is equivalent to [`quantileDeterministic`](/reference/functions/aggregate-functions/quantileDeterministic) but allows computing multiple quantile levels in a single pass, which is more efficient than calling individual quantile functions.
"#,
    syntax: r#"quantilesDeterministic(level1, level2, ...)(expr, determinator)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date` or `DateTime`. [`(U)Int*`](/reference/data-types/int-uint) or [`Int128`](/reference/data-types/int-uint) or [`UInt128`](/reference/data-types/int-uint) or [`Int256`](/reference/data-types/int-uint) or [`UInt256`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)
- `determinator` — Number whose hash is used instead of a random number generator in the reservoir sampling algorithm to make the result of sampling deterministic. [`UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#"- `level` — Levels of quantiles. One or more constant floating-point numbers from 0 to 1. We recommend using `level` values in the range of `[0.01, 0.99]`. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Array of approximate quantiles of the specified levels in the same order as the levels were specified. [`Array(Float64)`](/reference/data-types/array) or [`Array(Date)`](/reference/data-types/array) or [`Array(DateTime)`](/reference/data-types/array)"#,
    examples: r#"**Computing multiple deterministic quantiles**

```sql title=Query
SELECT quantilesDeterministic(0.25, 0.5, 0.75)(number, number) FROM numbers(10)
```

```response title=Response
┌─quantilesDeterministic(0.25, 0.5, 0.75)(number, number)─┐
│ [2.25,4.5,6.75]                                         │
└─────────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILESEXACT_9765530A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Exactly computes multiple [quantiles](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence at different levels simultaneously.

This function is equivalent to [`quantileExact`](/reference/functions/aggregate-functions/quantileExact) but allows computing multiple quantile levels in a single pass, which is more efficient than calling individual quantile functions.

To get exact values, all the passed values are combined into an array, which is then partially sorted. Therefore, the function consumes `O(n)` memory, where `n` is the number of values passed.
"#,
    syntax: r#"quantilesExact(level1, level2, ...)(expr)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date`, `DateTime` or `DateTime64`. [`(U)Int*`](/reference/data-types/int-uint) or [`Int128`](/reference/data-types/int-uint) or [`UInt128`](/reference/data-types/int-uint) or [`Int256`](/reference/data-types/int-uint) or [`UInt256`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#"- `level` — Levels of quantiles. One or more constant floating-point numbers from 0 to 1. We recommend using `level` values in the range of `[0.01, 0.99]`. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Array of quantiles of the specified levels in the same order as the levels were specified. For numeric data types the output format matches the input format. [`Array((U)Int*)`](/reference/data-types/array) or [`Array(Int128)`](/reference/data-types/array) or [`Array(UInt128)`](/reference/data-types/array) or [`Array(Int256)`](/reference/data-types/array) or [`Array(UInt256)`](/reference/data-types/array) or [`Array(Float*)`](/reference/data-types/array) or [`Array(Decimal*)`](/reference/data-types/array) or [`Array(Date)`](/reference/data-types/array) or [`Array(DateTime)`](/reference/data-types/array) or [`Array(DateTime64)`](/reference/data-types/array)"#,
    examples: r#"**Computing multiple exact quantiles**

```sql title=Query
SELECT quantilesExact(0.25, 0.5, 0.75)(number) FROM numbers(10)
```

```response title=Response
┌─quantilesExact(0.25, 0.5, 0.75)(number)─┐
│ [2,5,7]                                 │
└─────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILESEXACTWEIGHTED_2FAF5505: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Exactly computes multiple [quantiles](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence at different levels simultaneously, taking into account the weight of each element.

This function is equivalent to [`quantileExactWeighted`](/reference/functions/aggregate-functions/quantileExactWeighted) but allows computing multiple quantile levels in a single pass, which is more efficient than calling individual quantile functions.
"#,
    syntax: r#"quantilesExactWeighted(level1, level2, ...)(expr, weight)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date`, `DateTime` or `DateTime64`. [`(U)Int*`](/reference/data-types/int-uint) or [`Int128`](/reference/data-types/int-uint) or [`UInt128`](/reference/data-types/int-uint) or [`Int256`](/reference/data-types/int-uint) or [`UInt256`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `weight` — Column with weights of sequence members. Weight is a number of value occurrences. [`UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#"- `level` — Levels of quantiles. One or more constant floating-point numbers from 0 to 1. We recommend using `level` values in the range of `[0.01, 0.99]`. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Array of quantiles of the specified levels in the same order as the levels were specified. For numeric data types the output format matches the input format. [`Array((U)Int*)`](/reference/data-types/array) or [`Array(Int128)`](/reference/data-types/array) or [`Array(UInt128)`](/reference/data-types/array) or [`Array(Int256)`](/reference/data-types/array) or [`Array(UInt256)`](/reference/data-types/array) or [`Array(Float*)`](/reference/data-types/array) or [`Array(Decimal*)`](/reference/data-types/array) or [`Array(Date)`](/reference/data-types/array) or [`Array(DateTime)`](/reference/data-types/array) or [`Array(DateTime64)`](/reference/data-types/array)"#,
    examples: r#"**Computing multiple exact weighted quantiles**

```sql title=Query
SELECT quantilesExactWeighted(0.25, 0.5, 0.75)(number, 1) FROM numbers(10)
```

```response title=Response
┌─quantilesExactWeighted(0.25, 0.5, 0.75)(number, 1)─┐
│ [2,4,7]                                            │
└────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILESTDIGEST_694B1044: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes multiple approximate [quantiles](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence at different levels simultaneously using the [t-digest](https://github.com/tdunning/t-digest/blob/master/docs/t-digest-paper/histo.pdf) algorithm.

This function is equivalent to [`quantileTDigest`](/reference/functions/aggregate-functions/quantileTDigest) but allows computing multiple quantile levels in a single pass, which is more efficient than calling individual quantile functions.

Memory consumption is `ln(n)`, where `n` is a number of values. The result depends on the order of running the query, and is nondeterministic.

The performance of the function is lower than performance of [`quantiles`](/reference/functions/aggregate-functions/quantiles) or [`quantilesTiming`](/reference/functions/aggregate-functions/quantilesTiming). In terms of the ratio of State size to precision, this function is much better than `quantiles`.
"#,
    syntax: r#"quantilesTDigest(level1, level2, ...)(expr)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date` or `DateTime`. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    parameters: r#"- `level` — Levels of quantiles. One or more constant floating-point numbers from 0 to 1. We recommend using `level` values in the range of `[0.01, 0.99]`. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Array of approximate quantiles of the specified levels in the same order as the levels were specified. For `Date` and `DateTime` inputs the output format matches the input format. [`Array(Float32)`](/reference/data-types/array) or [`Array(Date)`](/reference/data-types/array) or [`Array(DateTime)`](/reference/data-types/array)"#,
    examples: r#"**Computing multiple quantiles with t-digest**

```sql title=Query
SELECT quantilesTDigest(0.25, 0.5, 0.75)(number) FROM numbers(100);
```

```response title=Response
┌─quantilesTDigest(0.25, 0.5, 0.75)(number)─┐
│ [24.75,49.5,74.25]                        │
└───────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILESTDIGESTWEIGHTED_52C2A1EC: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes multiple approximate [quantiles](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence at different levels simultaneously using the [t-digest](https://github.com/tdunning/t-digest/blob/master/docs/t-digest-paper/histo.pdf) algorithm.
The function takes into account the weight of each sequence member.

This function is equivalent to [`quantileTDigestWeighted`](/reference/functions/aggregate-functions/quantileTDigestWeighted) but allows computing multiple quantile levels in a single pass, which is more efficient than calling individual quantile functions.

The maximum error is 1%. Memory consumption is `ln(n)`, where `n` is a number of values.

The performance of the function is lower than performance of [`quantiles`](/reference/functions/aggregate-functions/quantiles) or [`quantilesTiming`](/reference/functions/aggregate-functions/quantilesTiming).
In terms of the ratio of State size to precision, this function is much better than `quantiles`.

The result depends on the order of running the query, and is nondeterministic.

:::note
Using `quantilesTDigestWeighted` [is not recommended for tiny data sets](https://github.com/tdunning/t-digest/issues/167#issuecomment-828650275) and can lead to significant error.
In this case, consider possibility of using [`quantilesTDigest`](/reference/functions/aggregate-functions/quantilesTDigest) instead.
:::
"#,
    syntax: r#"quantilesTDigestWeighted(level1, level2, ...)(expr, weight)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date` or `DateTime`. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)
- `weight` — Column with weights of sequence elements. Weight is a number of value occurrences. [`UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#"- `level` — Levels of quantiles. One or more constant floating-point numbers from 0 to 1. We recommend using `level` values in the range of `[0.01, 0.99]`. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Array of approximate quantiles of the specified levels in the same order as the levels were specified. For `Date` and `DateTime` inputs the output format matches the input format. [`Array(Float32)`](/reference/data-types/array) or [`Array(Date)`](/reference/data-types/array) or [`Array(DateTime)`](/reference/data-types/array)"#,
    examples: r#"**Computing multiple weighted quantiles with t-digest**

```sql title=Query
SELECT quantilesTDigestWeighted(0.25, 0.5, 0.75)(number, 1) FROM numbers(100);
```

```response title=Response
┌─quantilesTDigestWeighted(0.25, 0.5, 0.75)(number, 1)──┐
│ [24.75,49.5,74.25]                                    │
└───────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILESTIMING_EEB27C7C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes multiple [quantiles](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence at different levels simultaneously with determined precision.

This function is equivalent to [`quantileTiming`](/reference/functions/aggregate-functions/quantileTiming) but allows computing multiple quantile levels in a single pass, which is more efficient than calling individual quantile functions.

The result is deterministic (it does not depend on the query processing order). The function is optimized for working with sequences which describe distributions like loading web pages times or backend response times.

**Accuracy**

The calculation is accurate if:

- Total number of values does not exceed 5670.
- Total number of values exceeds 5670, but the page loading time is less than 1024ms.

Otherwise, the result of the calculation is rounded to the nearest multiple of 16 ms.

:::note
For calculating page loading time quantiles, this function is more effective and accurate than [`quantiles`](/reference/functions/aggregate-functions/quantiles).
:::
"#,
    syntax: r#"quantilesTiming(level1, level2, ...)(expr)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date` or `DateTime`. If negative values are passed to the function, the behavior is undefined. If the value is greater than 30,000 (a page loading time of more than 30 seconds), it is assumed to be 30,000. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    parameters: r#"- `level` — Levels of quantiles. One or more constant floating-point numbers from 0 to 1. We recommend using `level` values in the range of `[0.01, 0.99]`. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Array of quantiles of the specified levels in the same order as the levels were specified. [`Array(Float32)`](/reference/data-types/array)"#,
    examples: r#"**Computing multiple timing quantiles**

```sql title=Query
CREATE TABLE t (response_time UInt32) ENGINE = MemoryStore;
INSERT INTO t VALUES (72), (112), (126), (145), (104), (242), (313), (168), (108);

SELECT quantilesTiming(0.25, 0.5, 0.75)(response_time) FROM t;
```

```response title=Response
┌─quantilesTiming(0.25, 0.5, 0.75)(response_time)─┐
│ [108,126,168]                                   │
└─────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILESTIMINGWEIGHTED_049184E0: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes multiple [quantiles](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence at different levels simultaneously with determined precision, taking into account the weight of each sequence member.

This function is equivalent to [`quantileTimingWeighted`](/reference/functions/aggregate-functions/quantileTimingWeighted) but allows computing multiple quantile levels in a single pass, which is more efficient than calling individual quantile functions.

The result is deterministic (it does not depend on the query processing order). The function is optimized for working with sequences which describe distributions like loading web pages times or backend response times.

**Accuracy**

The calculation is accurate if:

- Total number of values does not exceed 5670.
- Total number of values exceeds 5670, but the page loading time is less than 1024ms.

Otherwise, the result of the calculation is rounded to the nearest multiple of 16 ms.

:::note
For calculating page loading time quantiles, this function is more effective and accurate than [`quantiles`](/reference/functions/aggregate-functions/quantiles).
:::
"#,
    syntax: r#"quantilesTimingWeighted(level1, level2, ...)(expr, weight)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date` or `DateTime`. If negative values are passed to the function, the behavior is undefined. If the value is greater than 30,000 (a page loading time of more than 30 seconds), it is assumed to be 30,000. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)
- `weight` — Column with weights of sequence elements. Weight is a number of value occurrences. [`UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#"- `level` — Levels of quantiles. One or more constant floating-point numbers from 0 to 1. We recommend using `level` values in the range of `[0.01, 0.99]`. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Array of quantiles of the specified levels in the same order as the levels were specified. [`Array(Float32)`](/reference/data-types/array)"#,
    examples: r#"**Computing multiple weighted timing quantiles**

```sql title=Query
SELECT quantilesTimingWeighted(0.5, 0.99)(response_time, weight) FROM t;
```

```response title=Response
┌─quantilesTimingWeighted(0.5, 0.99)(response_time, weight)─┐
│ [112, 162]                                                │
└───────────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILETDIGEST_444CF2FC: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes an approximate [quantile](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence using the [t-digest](https://github.com/tdunning/t-digest/blob/master/docs/t-digest-paper/histo.pdf) algorithm.

Memory consumption is `ln(n)`, where `n` is a number of values. The result depends on the order of running the query, and is nondeterministic.

The performance of the function is lower than performance of [`quantile`](/reference/functions/aggregate-functions/quantile) or [`quantileTiming`](/reference/functions/aggregate-functions/quantileTiming). In terms of the ratio of State size to precision, this function is much better than `quantile`.

When using multiple `quantile*` functions with different levels in a query, the internal states are not combined (that is, the query works less efficiently than it could). In this case, use the [`quantiles`](/reference/functions/aggregate-functions/quantiles#quantiles) function.
"#,
    syntax: r#"quantileTDigest(level)(expr)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date` or `DateTime`. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    parameters: r#"- `level` — Optional. Level of quantile. Constant floating-point number from 0 to 1. We recommend using a `level` value in the range of `[0.01, 0.99]`. Default value: 0.5. At `level=0.5` the function calculates median. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Approximate quantile of the specified level. For `Date` and `DateTime` inputs the output format matches the input format. [`Float32`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    examples: r#"**Computing quantile with t-digest**

```sql title=Query
SELECT quantileTDigest(number) FROM numbers(10);
```

```response title=Response
┌─quantileTDigest(number)─┐
│                     4.5 │
└─────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILETDIGESTWEIGHTED_34E1A06C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes an approximate [quantile](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence using the [t-digest](https://github.com/tdunning/t-digest/blob/master/docs/t-digest-paper/histo.pdf) algorithm.
The function takes into account the weight of each sequence member.

The maximum error is 1%.
Memory consumption is `ln(n)`, where `n` is a number of values.

The performance of the function is lower than performance of [`quantile`](/reference/functions/aggregate-functions/quantile) or [`quantileTiming`](/reference/functions/aggregate-functions/quantileTiming).
In terms of the ratio of State size to precision, this function is much better than `quantile`.

The result depends on the order of running the query, and is nondeterministic.

When using multiple `quantile*` functions with different levels in a query, the internal states are not combined (that is, the query works less efficiently than it could).
In this case, use the [`quantiles`](/reference/functions/aggregate-functions/quantiles#quantiles) function.

:::note
Using `quantileTDigestWeighted` [is not recommended for tiny data sets](https://github.com/tdunning/t-digest/issues/167#issuecomment-828650275) and can lead to significant error.
In this case, consider possibility of using [`quantileTDigest`](/reference/functions/aggregate-functions/quantileTDigest) instead.
:::
"#,
    syntax: r#"quantileTDigestWeighted(level)(expr, weight)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date` or `DateTime`. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)
- `weight` — Column with weights of sequence elements. Weight is a number of value occurrences. [`UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#"- `level` — Optional. Level of quantile. Constant floating-point number from 0 to 1. We recommend using a `level` value in the range of `[0.01, 0.99]`. Default value: 0.5. At `level=0.5` the function calculates median. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Approximate quantile of the specified level. For `Date` and `DateTime` inputs the output format matches the input format. [`Float32`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    examples: r#"**Computing weighted quantile with t-digest**

```sql title=Query
SELECT quantileTDigestWeighted(number, 1) FROM numbers(10);
```

```response title=Response
┌─quantileTDigestWeighted(number, 1)─┐
│                                4.5 │
└────────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILETIMING_4AE9DF4F: FunctionDocumentation = FunctionDocumentation {
    description: r#"
With the determined precision computes the [quantile](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence.

The result is deterministic (it does not depend on the query processing order).
The function is optimized for working with sequences which describe distributions like loading web pages times or backend response times.

When using multiple `quantile*` functions with different levels in a query, the internal states are not combined (that is, the query works less efficiently than it could).
In this case, use the [`quantiles`](/reference/functions/aggregate-functions/quantiles#quantiles) function.

**Accuracy**

The calculation is accurate if:

- Total number of values does not exceed 5670.
- Total number of values exceeds 5670, but the page loading time is less than 1024ms.

Otherwise, the result of the calculation is rounded to the nearest multiple of 16 ms.

:::note
For calculating page loading time quantiles, this function is more effective and accurate than [`quantile`](/reference/functions/aggregate-functions/quantile).
:::

:::note
If no values are passed to the function (when using `quantileTimingIf`), [NaN](/reference/data-types/float#nan-and-inf) is returned. The purpose of this is to differentiate these cases from cases that result in zero. See [ORDER BY clause](/reference/statements/select/order-by) for notes on sorting `NaN` values.
:::
"#,
    syntax: r#"quantileTiming(level)(expr)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date` or `DateTime`. If negative values are passed to the function, the behavior is undefined. If the value is greater than 30,000 (a page loading time of more than 30 seconds), it is assumed to be 30,000. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    parameters: r#"- `level` — Optional. Level of quantile. Constant floating-point number from 0 to 1. We recommend using a `level` value in the range of `[0.01, 0.99]`. Default value: 0.5. At `level=0.5` the function calculates median. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Quantile of the specified level. If no values are passed to the function (when using `quantileTimingIf`), NaN is returned. The purpose of this is to differentiate these cases from cases that result in zero. [`Float32`](/reference/data-types/float)"#,
    examples: r#"**Computing timing quantile**

```sql title=Query
CREATE TABLE t (response_time UInt32) ENGINE = MemoryStore;
INSERT INTO t VALUES (72), (112), (126), (145), (104), (242), (313), (168), (108);

SELECT quantileTiming(response_time) FROM t;
```

```response title=Response
┌─quantileTiming(response_time)─┐
│                           126 │
└───────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_QUANTILETIMINGWEIGHTED_847FD891: FunctionDocumentation = FunctionDocumentation {
    description: r#"
With the determined precision computes the [quantile](https://en.wikipedia.org/wiki/Quantile) of a numeric data sequence according to the weight of each sequence member.

The result is deterministic (it does not depend on the query processing order). The function is optimized for working with sequences which describe distributions like loading web pages times or backend response times.

When using multiple `quantile*` functions with different levels in a query, the internal states are not combined (that is, the query works less efficiently than it could). In this case, use the [`quantiles`](/reference/functions/aggregate-functions/quantiles#quantiles) function.

**Accuracy**

The calculation is accurate if:

- Total number of values does not exceed 5670.
- Total number of values exceeds 5670, but the page loading time is less than 1024ms.

Otherwise, the result of the calculation is rounded to the nearest multiple of 16 ms.

:::note
For calculating page loading time quantiles, this function is more effective and accurate than [`quantile`](/reference/functions/aggregate-functions/quantile).
:::

:::note
If no values are passed to the function (when using `quantileTimingIf`), [NaN](/reference/data-types/float#nan-and-inf) is returned. The purpose of this is to differentiate these cases from cases that result in zero. See [ORDER BY clause](/reference/statements/select/order-by) for notes on sorting `NaN` values.
:::
"#,
    syntax: r#"quantileTimingWeighted(level)(expr, weight)"#,
    arguments: r#"- `expr` — Expression over the column values resulting in numeric data types, `Date` or `DateTime`. If negative values are passed to the function, the behavior is undefined. If the value is greater than 30,000 (a page loading time of more than 30 seconds), it is assumed to be 30,000. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)
- `weight` — Column with weights of sequence elements. Weight is a number of value occurrences. [`UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#"- `level` — Optional. Level of quantile. Constant floating-point number from 0 to 1. We recommend using a `level` value in the range of `[0.01, 0.99]`. Default value: 0.5. At `level=0.5` the function calculates median. [`Float*`](/reference/data-types/float)"#,
    returned_value: r#"Quantile of the specified level. [`Float32`](/reference/data-types/float)"#,
    examples: r#"**Computing weighted timing quantile**

```sql title=Query
CREATE TABLE t (response_time UInt32, weight UInt32) ENGINE = MemoryStore;
INSERT INTO t VALUES (68, 1), (104, 2), (112, 3), (126, 2), (138, 1), (162, 1);

SELECT quantileTimingWeighted(response_time, weight) FROM t;
```

```response title=Response
┌─quantileTimingWeighted(response_time, weight)─┐
│                                           112 │
└───────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_RADIANS_017969BA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts degrees to radians."#,
    syntax: r#"radians(x)"#,
    arguments: r#"- `x` — Input in degrees. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns value in radians [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT radians(180)
```

```response title=Response
3.141592653589793
```
"#,
    introduced_in: r#"22.2.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_RAND_34D1C350: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns a random `UInt32` number with uniform distribution.

Uses a linear congruential generator with an initial state obtained from the system, which means that while it appears random, it's not truly random and can be predictable if the initial state is known.
For scenarios where true randomness is crucial, consider using alternative methods like system-level calls or integrating with external libraries.
"#,
    syntax: r#"random_uint32([x])"#,
    arguments: r#"- `x` — Optional and ignored. The only purpose of the argument is to prevent [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) when the same function call is used multiple times in a query. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns a random number of type `UInt32`. [`UInt32`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT random_uint32();
```

```response title=Response
1569354847
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RAND64_D06FB237: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns a random distributed `UInt64` number with uniform distribution.

Uses a linear congruential generator with an initial state obtained from the system, which means that while it appears random, it's not truly random and can be predictable if the initial state is known.
For scenarios where true randomness is crucial, consider using alternative methods like system-level calls or integrating with external libraries.
"#,
    syntax: r#"random_uint64([x])"#,
    arguments: r#"- `x` — Optional and ignored. The only purpose of the argument is to prevent [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) when the same function call is used multiple times in a query. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns a random UInt64 number with uniform distribution. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT random_uint64();
```

```response title=Response
15030268859237645412
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RANDOMFIXEDSTRING_8BF81A1E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Generates a random fixed-size string with the specified number of character.
The returned characters are not necessarily ASCII characters, i.e. they may not be printable.
"#,
    syntax: r#"random_fixed_string(length)"#,
    arguments: r#"- `length` — Length of the string in bytes. [`UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a string filled with random bytes. [`FixedString`](/reference/data-types/fixedstring)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT random_fixed_string(13) AS rnd, toTypeName(rnd)
```

```response title=Response
┌─rnd────────┬─toTypeName(random_fixed_string(13))─┐
│ j▒h㋖HɨZ'▒ │ FixedString(13)                   │
└────────────┴───────────────────────────────────┘
```
"#,
    introduced_in: r#"20.5.0"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RANDOMPRINTABLEASCII_D5F703C7: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Generates a random [ASCII](https://en.wikipedia.org/wiki/ASCII#Printable_characters) string with the specified number of characters.

If you pass `length < 0`, the behavior of the function is undefined.
"#,
    syntax: r#"random_printable_ascii(length[, x])"#,
    arguments: r#"- `length` — String length in bytes. [`(U)Int*`](/reference/data-types/int-uint)
- `x` — Optional and ignored. The only purpose of the argument is to prevent [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) when the same function call is used multiple times in a query. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns a string with a random set of ASCII printable characters. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT number, random_printable_ascii(30) AS str, length(str) FROM system.numbers LIMIT 3
```

```response title=Response
┌─number─┬─str────────────────────────────┬─length(random_printable_ascii(30))─┐
│      0 │ SuiCOSTvC0csfABSw=UcSzp2.`rv8x │                               30 │
│      1 │ 1Ag NlJ &RCN:*>HVPG;PE-nO"SUFD │                               30 │
│      2 │ /"+<"with:=LjJ Vm!c&hI*m#XTfzz │                               30 │
└────────┴────────────────────────────────┴──────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RANDOMSTRING_9AF24B16: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Generates a random string with the specified number of characters.
The returned characters are not necessarily ASCII characters, i.e. they may not be printable.
"#,
    syntax: r#"random_string(length[, x])"#,
    arguments: r#"- `length` — Length of the string in bytes. [`(U)Int*`](/reference/data-types/int-uint)
- `x` — Optional and ignored. The only purpose of the argument is to prevent [common subexpression elimination](/reference/functions/regular-functions/overview#common-subexpression-elimination) when the same function call is used multiple times in a query. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns a string filled with random bytes. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT random_string(5) AS str FROM numbers(2)
```

```response title=Response
���
�v6B�
```
"#,
    introduced_in: r#"20.5.0"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RANK_65DC5D2A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Ranks the current row within its partition with gaps. In other words, if the value of any row it encounters is equal to the value of a previous row then it will receive the same rank as that previous row.
The rank of the next row is then equal to the rank of the previous row plus a gap equal to the number of times the previous rank was given.

The [dense_rank](/reference/functions/window-functions/dense_rank) function provides the same behaviour but without gaps in ranking.

**Syntax**

```sql
rank ()
  OVER ([[PARTITION BY grouping_column] [ORDER BY sorting_column]
        [ROWS, RANGE, or GROUPS expression_to_bound_rows_withing_the_group]] | [window_name])
FROM table_name
WINDOW window_name as ([[PARTITION BY grouping_column] [ORDER BY sorting_column])
```

For more detail on window function syntax see: [Window Functions - Syntax](/reference/functions/window-functions/index#syntax).

**Returned value**

- A number for the current row within its partition, including gaps. [UInt64](/reference/data-types/int-uint).

**Example**


```sql title="Query"
CREATE TABLE salaries
(
    `team` String,
    `player` String,
    `salary` UInt32,
    `position` String
)
Engine = MemoryStore;

INSERT INTO salaries FORMAT sql_values
    ('Port Elizabeth Barbarians', 'Gary Chen', 195000, 'F'),
    ('New Coreystad Archdukes', 'Charles Juarez', 190000, 'F'),
    ('Port Elizabeth Barbarians', 'Michael Stanley', 150000, 'D'),
    ('New Coreystad Archdukes', 'Scott Harrison', 150000, 'D'),
    ('Port Elizabeth Barbarians', 'Robert George', 195000, 'M'),
    ('South Hampton Seagulls', 'Douglas Benson', 150000, 'M'),
    ('South Hampton Seagulls', 'James Henderson', 140000, 'M');
```

```sql title="Query"
SELECT player, salary,
       rank() OVER (ORDER BY salary DESC) AS rank
FROM salaries;
```

```response title="Response"
   ┌─player──────────┬─salary─┬─rank─┐
1. │ Gary Chen       │ 195000 │    1 │
2. │ Robert George   │ 195000 │    1 │
3. │ Charles Juarez  │ 190000 │    3 │
4. │ Douglas Benson  │ 150000 │    4 │
5. │ Michael Stanley │ 150000 │    4 │
6. │ Scott Harrison  │ 150000 │    4 │
7. │ James Henderson │ 140000 │    7 │
   └─────────────────┴────────┴──────┘
```"#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_REPEAT_32CF6DA1: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Concatenates a string as many times with itself as specified.
"#,
    syntax: r#"repeat(s, n)"#,
    arguments: r#"- `s` — The string to repeat. [`String`](/reference/data-types/string)
- `n` — The number of times to repeat the string. [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"A string containing string `s` repeated `n` times. If `n` is negative, the function returns the empty string. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT repeat('abc', 10)
```

```response title=Response
┌─repeat('abc', 10)──────────────┐
│ abcabcabcabcabcabcabcabcabcabc │
└────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_REVERSE_4D9C2073: FunctionDocumentation = FunctionDocumentation {
    description: r#"Reverses the order of the elements in the input array or the characters in the input string."#,
    syntax: r#"reverse(arr | str)"#,
    arguments: r#"- `arr | str` — The source array or string. [`Array(T)`](/reference/data-types/array) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array or string with the order of elements or characters reversed."#,
    examples: r#"**Reverse array**

```sql title=Query
SELECT reverse([1, 2, 3, 4]);
```

```response title=Response
[4, 3, 2, 1]
```

**Reverse string**

```sql title=Query
SELECT reverse('abcd');
```

```response title=Response
'dcba'
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Arrays"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_REVERSEUTF8_486B4E5A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Reverses a sequence of Unicode code points in a string.
Assumes that the string contains valid UTF-8 encoded text.
If this assumption is violated, no exception is thrown and the result is undefined."#,
    syntax: r#"reverse_utf8(s)"#,
    arguments: r#"- `s` — String containing valid UTF-8 encoded text. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a string with the sequence of Unicode code points reversed. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT reverse_utf8('DataStream');
```

```text
maertSataD
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_RIGHT_7C4F2940: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns a substring of string `s` with a specified `offset` starting from the right."#,
    syntax: r#"right(s, offset)"#,
    arguments: r#"- `s` — The string to calculate a substring from. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring)
- `offset` — The number of bytes of the offset. [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns:
- For positive `offset`, a substring of `s` with `offset` many bytes, starting from the right of the string.
- For negative `offset`, a substring of `s` with `length(s) - |offset|` bytes, starting from the right of the string.
- An empty string if `length` is `0`.
     [`String`](/reference/data-types/string)"#,
    examples: r#"**Positive offset**

```sql title=Query
SELECT right('Hello', 3)
```

```response title=Response
llo
```

**Negative offset**

```sql title=Query
SELECT right('Hello', -3)
```

```response title=Response
lo
```
"#,
    introduced_in: r#"22.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_RIGHTPAD_09AD287D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Pads a string from the right with spaces or with a specified string (multiple times, if needed) until the resulting string reaches the specified `length`."#,
    syntax: r#"right_pad(string, length[, pad_string])"#,
    arguments: r#"- `string` — Input string that should be padded. [`String`](/reference/data-types/string)
- `length` — The length of the resulting string. If the value is smaller than the input string length, then the input string is shortened to `length` characters. [`(U)Int*`](/reference/data-types/int-uint)
- `pad_string` — Optional. The string to pad the input string with. If not specified, then the input string is padded with spaces. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a right-padded string of the given length. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT right_pad('abc', 7, '*'), right_pad('abc', 7)
```

```response title=Response
┌─right_pad('abc', 7, '*')─┬─right_pad('abc', 7)─┐
│ abc****                 │ abc                │
└─────────────────────────┴────────────────────┘
```
"#,
    introduced_in: r#"21.8.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ROUND_9BBD993D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Rounds a value to a specified number of decimal places `N`.

- If `N > 0`, the function rounds to the right of the decimal point.
- If `N < 0`, the function rounds to the left of the decimal point.
- If `N = 0`, the function rounds to the next integer.

The function returns the nearest number of the specified order, breaking ties away from zero across floats, decimals, and integers. Use `round_even` for banker's rounding (ties to even).

If rounding causes an overflow (for example, `round(255, -1)`), the result is undefined."#,
    syntax: r#"round(x[, N])"#,
    arguments: r#"- `x` — A number to round. [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`(U)Int*`](/reference/data-types/int-uint)
- `N` — Optional. The number of decimal places to round to. Defaults to `0`. [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a rounded number of the same type as `x`. [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    examples: r#"**Float inputs**

```sql title=Query
SELECT number / 2 AS x, round(x) FROM system.numbers LIMIT 3;
```

```response title=Response
┌───x─┬─round(x)─┐
│   0 │        0 │
│ 0.5 │        1 │
│   1 │        1 │
└─────┴──────────┘
```

**Decimal inputs**

```sql title=Query
SELECT cast(number / 2 AS  Decimal(10,4)) AS x, round(x) FROM system.numbers LIMIT 3;
```

```response title=Response
┌───x─┬─round(x)─┐
│   0 │        0 │
│ 0.5 │        1 │
│   1 │        1 │
└─────┴──────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Rounding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ROW_NUMBER_D46E664B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Numbers the current row within its partition starting from 1.

**Syntax**

```sql
row_number (column_name)
  OVER ([[PARTITION BY grouping_column] [ORDER BY sorting_column]
        [ROWS, RANGE, or GROUPS expression_to_bound_rows_withing_the_group]] | [window_name])
FROM table_name
WINDOW window_name as ([[PARTITION BY grouping_column] [ORDER BY sorting_column])
```

For more detail on window function syntax see: [Window Functions - Syntax](/reference/functions/window-functions/index#syntax).

**Returned value**

- A number for the current row within its partition. [UInt64](/reference/data-types/int-uint).

**Example**


```sql title="Query"
CREATE TABLE salaries
(
    `team` String,
    `player` String,
    `salary` UInt32,
    `position` String
)
Engine = MemoryStore;

INSERT INTO salaries FORMAT sql_values
    ('Port Elizabeth Barbarians', 'Gary Chen', 195000, 'F'),
    ('New Coreystad Archdukes', 'Charles Juarez', 190000, 'F'),
    ('Port Elizabeth Barbarians', 'Michael Stanley', 150000, 'D'),
    ('New Coreystad Archdukes', 'Scott Harrison', 150000, 'D'),
    ('Port Elizabeth Barbarians', 'Robert George', 195000, 'M');
```

```sql title="Query"
SELECT player, salary,
       row_number() OVER (ORDER BY salary DESC) AS row_number
FROM salaries;
```

```response title="Response"
   ┌─player──────────┬─salary─┬─row_number─┐
1. │ Gary Chen       │ 195000 │          1 │
2. │ Robert George   │ 195000 │          2 │
3. │ Charles Juarez  │ 190000 │          3 │
4. │ Scott Harrison  │ 150000 │          4 │
5. │ Michael Stanley │ 150000 │          5 │
   └─────────────────┴────────┴────────────┘
```"#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_SHA1_9A9F4EB6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the SHA1 hash of the given string.
"#,
    syntax: r#"sha1(s)"#,
    arguments: r#"- `s` — The input string to hash [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the SHA1 hash of the given input string as a fixed-length string. [`FixedString(20)`](/reference/data-types/fixedstring)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT hex_encode(sha1('abc'));
```

```response title=Response
┌─hex_encode(sha1('abc'))─────────────────────────┐
│ A9993E364706816ABA3E25717850C26C9CD0D89D │
└──────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Hash"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SHA256_B505DF5A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the SHA256 hash of the given string.
"#,
    syntax: r#"sha256(s)"#,
    arguments: r#"- `s` — The input string to hash. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the SHA256 hash of the given input string as a fixed-length string. [`FixedString(32)`](/reference/data-types/fixedstring)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT hex_encode(sha256('abc'));
```

```response title=Response
┌─hex_encode(sha256('abc'))───────────────────────────────────────────────┐
│ BA7816BF8F01CFEA414140DE5DAE2223B00361A396177A9CB410FF61F20015AD │
└──────────────────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Hash"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SHA512_DB6C5A35: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the SHA512 hash of the given string.
"#,
    syntax: r#"sha512(s)"#,
    arguments: r#"- `s` — The input string to hash [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the SHA512 hash of the given input string as a fixed-length string. [`FixedString(64)`](/reference/data-types/fixedstring)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT hex_encode(sha512('abc'));
```

```response title=Response
┌─hex_encode(sha512('abc'))───────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│ DDAF35A193617ABACC417349AE20413112E6FA4E89A97EA20A9EEEE64B55D39A2192992A274FC1A836BA3C23A3FEEBBD454D4423643CE80E2A9AC94FA54CA49F │
└──────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Hash"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SIGN_04B29480: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the sign of a real number."#,
    syntax: r#"sign(x)"#,
    arguments: r#"- `x` — Values from -∞ to +∞. [`(U)Int*`](/reference/data-types/int-uint) or [`Decimal*`](/reference/data-types/decimal) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `-1` for `x < 0`, `0` for `x = 0`, `1` for `x > 0`. [`Int8`](/reference/data-types/int-uint)"#,
    examples: r#"**Sign for zero**

```sql title=Query
SELECT sign(0)
```

```response title=Response
0
```

**Sign for positive**

```sql title=Query
SELECT sign(1)
```

```response title=Response
1
```

**Sign for negative**

```sql title=Query
SELECT sign(-1)
```

```response title=Response
-1
```
"#,
    introduced_in: r#"21.2.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SIN_7D27E4A7: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the sine of the argument."#,
    syntax: r#"sin(x)"#,
    arguments: r#"- `x` — The number whose sine will be returned. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the sine of x."#,
    examples: r#"**simple**

```sql title=Query
SELECT sin(1.23)
```

```response title=Response
0.9424888019316975
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SINH_A7CD83FE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the hyperbolic sine."#,
    syntax: r#"sinh(x)"#,
    arguments: r#"- `x` — The angle, in radians. Values from the interval: -∞ < x < +∞. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns values from the interval: -∞ < sinh(x) < +∞ [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT sinh(0)
```

```response title=Response
0
```
"#,
    introduced_in: r#"20.12.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SIPHASH64_EE5428BD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Produces a 64-bit [SipHash](https://en.wikipedia.org/wiki/SipHash) hash value.

This is a cryptographic hash function. It works at least three times faster than the [`md5`](#md5) hash function.

The function [interprets](/reference/functions/regular-functions/type-conversion-functions#reinterpretAsString) all the input parameters as strings and calculates the hash value for each of them.
It then combines the hashes using the following algorithm:

1. The first and the second hash value are concatenated to an array which is hashed.
2. The previously calculated hash value and the hash of the third input parameter are hashed in a similar way.
3. This calculation is repeated for all remaining hash values of the original input.

:::note
the calculated hash values may be equal for the same input values of different argument types.
This affects for example integer types of different size, named and unnamed `Tuple` with the same data, `Map` and the corresponding `Array(Tuple(key, value))` type with the same data.
:::"#,
    syntax: r#"siphash64(arg1[, arg2, ...])"#,
    arguments: r#"- `arg1[, arg2, ...]` — A variable number of input arguments. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns a computed hash value of the input arguments. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT siphash64(array('e','x','a'), 'mple', 10, to_datetime('2019-06-15 23:00:00')) AS SipHash, toTypeName(SipHash) AS type;
```

```response title=Response
┌──────────────SipHash─┬─type───┐
│ 11400366955626497465 │ UInt64 │
└──────────────────────┴────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Hash"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SPLITBYCHAR_69DF7648: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Splits a string separated by a specified constant string `separator` of exactly one character into an array of substrings.
Empty substrings may be selected if the separator occurs at the beginning or end of the string, or if there are multiple consecutive separators.

:::note
A positive `max_substrings` limits the number of returned elements; the remaining input is discarded. Zero leaves the number of elements unlimited.
:::

Empty substrings may be selected when:
- A separator occurs at the beginning or end of the string
- There are multiple consecutive separators
- The original string `s` is empty"#,
    syntax: r#"split_by_char(separator, s[, max_substrings])"#,
    arguments: r#"- `separator` — The separator must be a single-byte character. [`String`](/reference/data-types/string)
- `s` — The string to split. [`String`](/reference/data-types/string)
- `max_substrings` — Optional. If `max_substrings > 0`, the returned array will contain at most `max_substrings` substrings, otherwise the function will return as many substrings as possible. The default value is `0`.  [`Int64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array of selected substrings. [`Array(String)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT split_by_char(',', '1,2,3,abcde');
```

```response title=Response
┌─split_by_char(⋯2,3,abcde')─┐
│ ['1','2','3','abcde']    │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String Splitting"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SPLITBYREGEXP_97F523B4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Splits a string which is separated by the provided regular expression into an array of substrings.
If the provided regular expression is empty, it will split the string into an array of single characters.
If no match is found for the regular expression, the string won't be split.

Empty substrings may be selected when:
- a non-empty regular expression match occurs at the beginning or end of the string
- there are multiple consecutive non-empty regular expression matches
- the original string string is empty while the regular expression is not empty.

:::note
A positive `max_substrings` limits the number of returned elements; the remaining input is discarded. Zero leaves the number of elements unlimited.
:::"#,
    syntax: r#"split_by_regex(regexp, s[, max_substrings])"#,
    arguments: r#"- `regexp` — Regular expression. Constant. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring)
- `s` — The string to split. [`String`](/reference/data-types/string)
- `max_substrings` — Optional. When `max_substrings > 0`, the returned substrings will be no more than `max_substrings`, otherwise the function will return as many substrings as possible. Default value: `0`. [`Int64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array of the selected substrings of `s`. [`Array(String)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT split_by_regex('\\d+', 'a12bc23de345f');
```

```response title=Response
┌─splitByRegex⋯c23de345f')─┐
│ ['a12bc23de345f']        │
└──────────────────────────┘
```

**Empty regexp**

```sql title=Query
SELECT split_by_regex('', 'abcde');
```

```response title=Response
┌─split_by_regex('', 'abcde')─┐
│ ['a','b','c','d','e']      │
└────────────────────────────┘
```
"#,
    introduced_in: r#"21.6.0"#,
    categories: r#"String Splitting"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SPLITBYSTRING_4B8AFD25: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Splits a string with a constant `separator` consisting of multiple characters into an array of substrings.
If the string `separator` is empty, it will split the string `s` into an array of single characters.

Empty substrings may be selected when:
- A non-empty separator occurs at the beginning or end of the string
- There are multiple consecutive non-empty separators
- The original string `s` is empty while the separator is not empty

:::note
A positive `max_substrings` limits the number of returned elements; the remaining input is discarded. Zero leaves the number of elements unlimited.
:::"#,
    syntax: r#"split_by_string(separator, s[, max_substrings])"#,
    arguments: r#"- `separator` — The separator. [`String`](/reference/data-types/string)
- `s` — The string to split. [`String`](/reference/data-types/string)
- `max_substrings` — Optional. When `max_substrings > 0`, the returned substrings will be no more than `max_substrings`, otherwise the function will return as many substrings as possible. Default value: `0`. [`Int64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array of selected substrings of `s` [`Array(String)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT split_by_string(', ', '1, 2 3, 4,5, abcde');
```

```response title=Response
┌─splitByStrin⋯4,5, abcde')─┐
│ ['1','2 3','4,5','abcde'] │
└───────────────────────────┘
```

**Empty separator**

```sql title=Query
SELECT split_by_string('', 'abcde');
```

```response title=Response
┌─split_by_string('', 'abcde')─┐
│ ['a','b','c','d','e']      │
└────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String Splitting"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SPLITBYWHITESPACE_50748E3F: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Splits a string which is separated by whitespace characters into an array of substrings.

:::note
A positive `max_substrings` limits the number of returned elements; the remaining input is discarded. Zero leaves the number of elements unlimited.
:::"#,
    syntax: r#"split_by_whitespace(s[, max_substrings])"#,
    arguments: r#"- `s` — The string to split. [`String`](/reference/data-types/string)
- `max_substrings` — Optional. When `max_substrings > 0`, the returned substrings will be no more than `max_substrings`, otherwise the function will return as many substrings as possible. Default value: `0`. [`Int64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns an array of the selected substrings of `s`. [`Array(String)`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT split_by_whitespace('  1!  a,  b.  ');
```

```response title=Response
['1!','a,','b.']
```
"#,
    introduced_in: r#"21.9.0"#,
    categories: r#"String Splitting"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SQRT_DD1DE98E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the square root of the argument."#,
    syntax: r#"sqrt(x)"#,
    arguments: r#"- `x` — The number for which to find the square root of. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the square root of x [`Float*`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT sqrt(16);
```

```response title=Response
4
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_STARTSWITH_A2D3455B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Checks whether a string begins with the provided string."#,
    syntax: r#"starts_with(s, prefix)"#,
    arguments: r#"- `s` — String to check. [`String`](/reference/data-types/string)
- `prefix` — Prefix to check for. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns `1` if `s` starts with `prefix`, otherwise `0`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"```sql
SELECT starts_with('DataStream', 'Data');
```

```text
1
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_STDDEVPOP_F6E0683D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the population standard deviation of a numeric data sequence.
The result is equal to the square root of [`varPop`](/reference/functions/aggregate-functions/varPop).

:::note
This function uses a numerically unstable algorithm. If you need [numerical stability](https://en.wikipedia.org/wiki/Numerical_stability) in calculations, use the [`stddevPopStable`](/reference/functions/aggregate-functions/stddevPopStable) function. It works slower but provides a lower computational error.
:::
"#,
    syntax: r#"stddevPop(x)"#,
    arguments: r#"- `x` — Population of values to find the standard deviation of. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the square root of population variance of `x`. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Computing population standard deviation**

```sql title=Query
CREATE TABLE test_data (population UInt8) ENGINE = Log;
INSERT INTO test_data VALUES (3),(3),(3),(4),(4),(5),(5),(7),(11),(15);

SELECT stddevPop(population) AS stddev FROM test_data;
```

```response title=Response
┌────────────stddev─┐
│ 3.794733192202055 │
└───────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_STDDEVSAMP_F942ECB3: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the sample standard deviation of a numeric data sequence.
The result is equal to the square root of [`varSamp`](/reference/functions/aggregate-functions/varSamp).

:::note
This function uses a numerically unstable algorithm.
If you need [numerical stability](https://en.wikipedia.org/wiki/Numerical_stability) in calculations, use the [`stddevSampStable`](/reference/functions/aggregate-functions/stddevSampStable) function. It works slower but provides a lower computational error.
:::
"#,
    syntax: r#"stddevSamp(x)"#,
    arguments: r#"- `x` — Values for which to find the square root of sample variance. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the square root of sample variance of `x`. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Computing sample standard deviation**

```sql title=Query
DROP TABLE IF EXISTS test_data;
CREATE TABLE test_data
(
    population UInt8,
)
ENGINE = Log;

INSERT INTO test_data VALUES (3),(3),(3),(4),(4),(5),(5),(7),(11),(15);

SELECT
    stddevSamp(population)
FROM test_data;
```

```response title=Response
┌─stddevSamp(population)─┐
│                      4 │
└────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_STRING_AGG_976247A4: FunctionDocumentation = FunctionDocumentation {
    description: r#""#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#""#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_SUBSTRING_E83AED3D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the substring of a string `s` which starts at the specified byte index `offset`.
Byte counting starts from 1 with the following logic:
- If `offset` is `0`, an empty string is returned.
- If `offset` is negative, the substring starts `offset` characters from the end of the string, rather than from the beginning.

An optional argument `length` specifies the maximum number of bytes the returned substring may have.

See also the [`digits`](/reference/functions/regular-functions/other-functions#digits) function, which performs the analogous operation on the digits of a number."#,
    syntax: r#"substring(s, offset[, length])"#,
    arguments: r#"- `s` — The string to calculate a substring from. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring) or [`Enum`](/reference/data-types/enum)
- `offset` — The starting position of the substring in `s`. [`(U)Int*`](/reference/data-types/int-uint)
- `length` — Optional. The maximum length of the substring. [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a substring of `s` with `length` many bytes, starting at index `offset`. [`String`](/reference/data-types/string)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT 'database' AS db, substring(db, 5), substring(db, 5, 1)
```

```response title=Response
┌─db───────┬─substring('database', 5)─┬─substring('database', 5, 1)─┐
│ database │ base                     │ b                           │
└──────────┴──────────────────────────┴─────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SUBTRACTDAYS_82AC8C8B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Subtracts a specified number of days from a date, a date with time or a string-encoded date or date with time.
"#,
    syntax: r#"subtract_days(datetime, num)"#,
    arguments: r#"- `datetime` — Date or date with time to subtract specified number of days from. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`String`](/reference/data-types/string)
- `num` — Number of days to subtract. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `datetime` minus `num` days [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Subtract days from different date types**

```sql title=Query
WITH
    to_date('2024-01-01') AS date,
    to_datetime('2024-01-01 00:00:00') AS date_time,
    '2024-01-01 00:00:00' AS date_time_string
SELECT
    subtract_days(date, 31) AS subtract_days_with_date,
    subtract_days(date_time, 31) AS subtract_days_with_date_time,
    subtract_days(date_time_string, 31) AS subtract_days_with_date_time_string
```

```response title=Response
┌─subtract_days_with_date─┬─subtract_days_with_date_time─┬─subtract_days_with_date_time_string─┐
│              2023-12-01 │          2023-12-01 00:00:00 │             2023-12-01 00:00:00.000 │
└─────────────────────────┴──────────────────────────────┴─────────────────────────────────────┘
```

**Using alternative INTERVAL syntax**

```sql title=Query
SELECT dateSub('1998-06-16'::Date, INTERVAL 10 day)
```

```response title=Response
┌─minus(CAST('⋯valDay(10))─┐
│               1998-06-06 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SUBTRACTMONTHS_5326B9A6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Subtracts a specified number of months from a date, a date with time or a string-encoded date or date with time.
"#,
    syntax: r#"subtract_months(datetime, num)"#,
    arguments: r#"- `datetime` — Date or date with time to subtract specified number of months from. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`String`](/reference/data-types/string)
- `num` — Number of months to subtract. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `datetime` minus `num` months [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Subtract months from different date types**

```sql title=Query
WITH
    to_date('2024-01-01') AS date,
    to_datetime('2024-01-01 00:00:00') AS date_time,
    '2024-01-01 00:00:00' AS date_time_string
SELECT
    subtract_months(date, 1) AS subtract_months_with_date,
    subtract_months(date_time, 1) AS subtract_months_with_date_time,
    subtract_months(date_time_string, 1) AS subtract_months_with_date_time_string
```

```response title=Response
┌─subtract_months_with_date─┬─subtract_months_with_date_time─┬─subtract_months_with_date_time_string─┐
│                2023-12-01 │            2023-12-01 00:00:00 │               2023-12-01 00:00:00.000 │
└───────────────────────────┴────────────────────────────────┴───────────────────────────────────────┘
```

**Using alternative INTERVAL syntax**

```sql title=Query
SELECT dateSub('1998-06-16'::Date, INTERVAL 10 month)
```

```response title=Response
┌─minus(CAST('⋯lMonth(10))─┐
│               1997-08-16 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SUBTRACTQUARTERS_E241F52D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Subtracts a specified number of quarters from a date, a date with time or a string-encoded date or date with time.
"#,
    syntax: r#"subtract_quarters(datetime, num)"#,
    arguments: r#"- `datetime` — Date or date with time to subtract specified number of quarters from. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`String`](/reference/data-types/string)
- `num` — Number of quarters to subtract. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `datetime` minus `num` quarters [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Subtract quarters from different date types**

```sql title=Query
WITH
    to_date('2024-01-01') AS date,
    to_datetime('2024-01-01 00:00:00') AS date_time,
    '2024-01-01 00:00:00' AS date_time_string
SELECT
    subtract_quarters(date, 1) AS subtract_quarters_with_date,
    subtract_quarters(date_time, 1) AS subtract_quarters_with_date_time,
    subtract_quarters(date_time_string, 1) AS subtract_quarters_with_date_time_string
```

```response title=Response
┌─subtract_quarters_with_date─┬─subtract_quarters_with_date_time─┬─subtract_quarters_with_date_time_string─┐
│                  2023-10-01 │              2023-10-01 00:00:00 │                 2023-10-01 00:00:00.000 │
└─────────────────────────────┴──────────────────────────────────┴─────────────────────────────────────────┘
```

**Using alternative INTERVAL syntax**

```sql title=Query
SELECT dateSub('1998-06-16'::Date, INTERVAL 10 quarter)
```

```response title=Response
┌─minus(CAST('1998-06-16', 'Date'), to_interval_quarter(10))─┐
│                                               1995-12-16 │
└──────────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SUBTRACTWEEKS_40E2F347: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Subtracts a specified number of weeks from a date, a date with time or a string-encoded date or date with time.
"#,
    syntax: r#"subtract_weeks(datetime, num)"#,
    arguments: r#"- `datetime` — Date or date with time to subtract specified number of weeks from. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`String`](/reference/data-types/string)
- `num` — Number of weeks to subtract. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `datetime` minus `num` weeks [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Subtract weeks from different date types**

```sql title=Query
WITH
    to_date('2024-01-01') AS date,
    to_datetime('2024-01-01 00:00:00') AS date_time,
    '2024-01-01 00:00:00' AS date_time_string
SELECT
    subtract_weeks(date, 1) AS subtract_weeks_with_date,
    subtract_weeks(date_time, 1) AS subtract_weeks_with_date_time,
    subtract_weeks(date_time_string, 1) AS subtract_weeks_with_date_time_string
```

```response title=Response
┌─subtract_weeks_with_date─┬─subtract_weeks_with_date_time─┬─subtract_weeks_with_date_time_string─┐
│               2023-12-25 │           2023-12-25 00:00:00 │              2023-12-25 00:00:00.000 │
└──────────────────────────┴───────────────────────────────┴──────────────────────────────────────┘
```

**Using alternative INTERVAL syntax**

```sql title=Query
SELECT dateSub('1998-06-16'::Date, INTERVAL 10 week)
```

```response title=Response
┌─minus(CAST('⋯alWeek(10))─┐
│               1998-04-07 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SUBTRACTYEARS_61544015: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Subtracts a specified number of years from a date, a date with time or a string-encoded date or date with time.
"#,
    syntax: r#"subtract_years(datetime, num)"#,
    arguments: r#"- `datetime` — Date or date with time to subtract specified number of years from. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`String`](/reference/data-types/string)
- `num` — Number of years to subtract. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns `datetime` minus `num` years [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Subtract years from different date types**

```sql title=Query
WITH
    to_date('2024-01-01') AS date,
    to_datetime('2024-01-01 00:00:00') AS date_time,
    '2024-01-01 00:00:00' AS date_time_string
SELECT
    subtract_years(date, 1) AS subtract_years_with_date,
    subtract_years(date_time, 1) AS subtract_years_with_date_time,
    subtract_years(date_time_string, 1) AS subtract_years_with_date_time_string
```

```response title=Response
┌─subtract_years_with_date─┬─subtract_years_with_date_time─┬─subtract_years_with_date_time_string─┐
│               2023-01-01 │           2023-01-01 00:00:00 │              2023-01-01 00:00:00.000 │
└──────────────────────────┴───────────────────────────────┴──────────────────────────────────────┘
```

**Using alternative INTERVAL syntax**

```sql title=Query
SELECT dateSub('1998-06-16'::Date, INTERVAL 10 year)
```

```response title=Response
┌─minus(CAST('⋯alYear(10))─┐
│               1988-06-16 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SUM_1D623B89: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the sum of numeric values.
"#,
    syntax: r#"sum(num)"#,
    arguments: r#"- `num` — Column of numeric values. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the sum of the values. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    examples: r#"**Computing sum of employee salaries**

```sql title=Query
CREATE TABLE employees
(
    id UInt32,
    name String,
    salary UInt32
)
ENGINE = MemoryStore;

INSERT INTO employees VALUES
    (87432, 'John Smith', 45680),
    (59018, 'Jane Smith', 72350),
    (20376, 'Ivan Ivanovich', 58900),
    (71245, 'Anastasia Ivanovna', 89210);

SELECT sum(salary) FROM employees;
```

```response title=Response
┌─sum(salary)─┐
│      266140 │
└─────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_SUMCOUNT_DB9DDC28: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a tuple containing the sum and the number of non-NULL input values. The sum uses the same result type and accumulation rules as `sum`; the count is UInt64."#,
    syntax: r#"sumCount(x)"#,
    arguments: r#"- `x` — Input value. [`(U)Int*`](/reference/data-types/int-uint) or [`Float`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns a tuple `(sum, count)`, where `sum` is the sum of numbers and `count` is the number of rows with not-NULL values. [`Tuple`](/reference/data-types/tuple)"#,
    examples: r#"```sql
SELECT sumCount(number) FROM numbers(20);
```

```text
(190,20)
```
"#,
    introduced_in: r#"21.6.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_SUMMAPWITHOVERFLOW_9BF416C4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Totals a `value` array according to the keys specified in the `key` array. Returns a tuple of two arrays: keys in sorted order, and values summed for the corresponding keys.
It differs from the [`sumMap`](/reference/functions/aggregate-functions/sumMap) function in that it does summation with overflow - i.e. returns the same data type for the summation as the argument data type.

:::note
- Passing a tuple of key and value arrays is identical to passing an array of keys and an array of values.
- The number of elements in `key` and `value` must be the same for each row that is totaled.
:::
"#,
    syntax: r#"sumMapWithOverflow(key, value)
sumMapWithOverflow(Tuple(key, value))"#,
    arguments: r#"- `key` — Array of keys. [`Array`](/reference/data-types/array)
- `value` — Array of values. [`Array`](/reference/data-types/array)"#,
    parameters: r#""#,
    returned_value: r#"Returns a tuple of two arrays: keys in sorted order, and values summed for the corresponding keys. [`Tuple(Array, Array)`](/reference/data-types/tuple)"#,
    examples: r#"**Array syntax demonstrating overflow behavior**

```sql title=Query
CREATE TABLE sum_map(
    date Date,
    timeslot DateTime,
    statusMap Nested(
        status UInt8,
        requests UInt8
    ),
    statusMapTuple Tuple(Array(Int8), Array(Int8))
) ENGINE = MemoryStore;

INSERT INTO sum_map VALUES
    ('2000-01-01', '2000-01-01 00:00:00', [1, 2, 3], [10, 10, 10], ([1, 2, 3], [10, 10, 10])),
    ('2000-01-01', '2000-01-01 00:00:00', [3, 4, 5], [10, 10, 10], ([3, 4, 5], [10, 10, 10])),
    ('2000-01-01', '2000-01-01 00:01:00', [4, 5, 6], [10, 10, 10], ([4, 5, 6], [10, 10, 10])),
    ('2000-01-01', '2000-01-01 00:01:00', [6, 7, 8], [10, 10, 10], ([6, 7, 8], [10, 10, 10]));

SELECT
    timeslot,
    toTypeName(sumMap(statusMap.status, statusMap.requests)),
    toTypeName(sumMapWithOverflow(statusMap.status, statusMap.requests))
FROM sum_map
GROUP BY timeslot;
```

```response title=Response
┌────────────timeslot─┬─toTypeName(sumMap⋯usMap.requests))─┬─toTypeName(sumMa⋯usMap.requests))─┐
│ 2000-01-01 00:01:00 │ Tuple(Array(UInt8), Array(UInt64)) │ Tuple(Array(UInt8), Array(UInt8)) │
│ 2000-01-01 00:00:00 │ Tuple(Array(UInt8), Array(UInt64)) │ Tuple(Array(UInt8), Array(UInt8)) │
└─────────────────────┴────────────────────────────────────┴───────────────────────────────────┘
```

**Tuple syntax with same result**

```sql title=Query
SELECT
    timeslot,
    toTypeName(sumMap(statusMapTuple)),
    toTypeName(sumMapWithOverflow(statusMapTuple))
FROM sum_map
GROUP BY timeslot;
```

```response title=Response
┌────────────timeslot─┬─toTypeName(sumMap(statusMapTuple))─┬─toTypeName(sumM⋯tatusMapTuple))─┐
│ 2000-01-01 00:01:00 │ Tuple(Array(Int8), Array(Int64))   │ Tuple(Array(Int8), Array(Int8)) │
│ 2000-01-01 00:00:00 │ Tuple(Array(Int8), Array(Int64))   │ Tuple(Array(Int8), Array(Int8)) │
└─────────────────────┴────────────────────────────────────┴─────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_SUMWITHOVERFLOW_AC55F1ED: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Computes a sum of numeric values, using the same data type for the result as for the input parameters.
If the sum exceeds the maximum value for this data type, it is calculated with overflow.
"#,
    syntax: r#"sumWithOverflow(num)"#,
    arguments: r#"- `num` — Column of numeric values. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"The sum of the values. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    examples: r#"**Demonstrating overflow behavior with UInt16**

```sql title=Query
CREATE TABLE employees
(
    id UInt32,
    name String,
    monthly_salary UInt16 -- selected so that the sum of values produces an overflow
)
ENGINE = MemoryStore;

INSERT INTO employees VALUES
    (1, 'John', 20000),
    (2, 'Jane', 18000),
    (3, 'Bob', 12000),
    (4, 'Alice', 10000),
    (5, 'Charlie', 8000);

-- Query for the total amount of the employee salaries using the sum and sumWithOverflow functions and show their types using the toTypeName function
-- For the sum function the resulting type is UInt64, big enough to contain the sum, whilst for sumWithOverflow the resulting type remains as UInt16.

SELECT
    sum(monthly_salary) AS no_overflow,
    sumWithOverflow(monthly_salary) AS overflow,
    toTypeName(no_overflow),
    toTypeName(overflow)
FROM employees;
```

```response title=Response
┌─no_overflow─┬─overflow─┬─toTypeName(no_overflow)─┬─toTypeName(overflow)─┐
│       68000 │     2464 │ UInt64                  │ UInt16               │
└─────────────┴──────────┴─────────────────────────┴──────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_TAN_5B2D4484: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the tangent of the argument."#,
    syntax: r#"tan(x)"#,
    arguments: r#"- `x` — The angle in radians. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the tangent of `x`. [`Float*`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT tan(0);
```

```response title=Response
0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TANH_5C0DBBA3: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the hyperbolic tangent."#,
    syntax: r#"tanh(x)"#,
    arguments: r#"- `x` — The angle in radians. Values from the interval: -∞ < x < +∞. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns values from the interval: -1 < tanh(x) < 1 [`Float*`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT tanh(0)
```

```response title=Response
0
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_THROWIF_C6220ABF: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Throw an exception if argument x is true.
To use the `error_code` argument, configuration parameter `allow_custom_error_code_in_throw` must be enabled."#,
    syntax: r#"throw_if(x[, message[, error_code]])"#,
    arguments: r#"- `x` — The condition to check. [`Any`](/reference/data-types)
- `message` — Optional. Custom error message. [`const String`](/reference/data-types/string)
- `error_code` — Optional. Custom error code. [`const Int8/16/32`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns `0` if the condition is false, throws an exception if the condition is true. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT throw_if(number = 3, 'Too many') FROM numbers(10);
```

```response title=Response
↙ Progress: 0.00 rows, 0.00 B (0.00 rows/s., 0.00 B/s.) Received exception from server (version 19.14.1):
Code: 395. DB::Exception: Received from localhost:9000. DB::Exception: Too many.
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Other"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TIMEDIFF_E7D8ABCB: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the difference between two dates or dates with time values in seconds.
The difference is calculated as `enddate` - `startdate`.

This function is equivalent to `date_diff('second', startdate, enddate)`.

For calculating time differences in other units (hours, days, months, etc.), use the [`date_diff`](#date_diff) function instead.
"#,
    syntax: r#"time_diff_seconds(startdate, enddate)"#,
    arguments: r#"- `startdate` — The first time value to subtract (the subtrahend). [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `enddate` — The second time value to subtract from (the minuend). [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the difference between `enddate` and `startdate` expressed in seconds. [`Int64`](/reference/data-types/int-uint)"#,
    examples: r#"**Calculate time difference in seconds**

```sql title=Query
SELECT time_diff_seconds(to_datetime('2018-01-01 22:00:00'), to_datetime('2018-01-02 23:00:00')) AS res
```

```response title=Response
┌───res─┐
│ 90000 │
└───────┘
```

**Calculate time difference and convert to hours**

```sql title=Query
SELECT time_diff_seconds(to_datetime('2018-01-01 22:00:00'), to_datetime('2018-01-02 23:00:00')) / 3600 AS hours
```

```response title=Response
┌─hours─┐
│    25 │
└───────┘
```

**Equivalent to date_diff with seconds**

```sql title=Query
SELECT
    time_diff_seconds(to_datetime('2021-12-29'), to_datetime('2022-01-01')) AS time_diff_result,
    date_diff('second', to_datetime('2021-12-29'), to_datetime('2022-01-01')) AS date_diff_result
```

```response title=Response
┌─time_diff_result─┬─date_diff_result─┐
│           259200 │           259200 │
└──────────────────┴──────────────────┘
```
"#,
    introduced_in: r#"23.4.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TIMEZONE_B2C6CC48: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the time zone name of the current session or converts a time zone
offset or name to a canonical time zone name.
"#,
    syntax: r#"timezone()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Returns the canonical time zone name as a [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT timezone()
```

```response title=Response
┌─timezone()───────┐
│ Europe/Amsterdam │
└──────────────────┘
```
"#,
    introduced_in: r#"21.4.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_TIMEZONEOFFSET_5DD9F3A7: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the timezone offset in seconds from [UTC](https://en.wikipedia.org/wiki/Coordinated_Universal_Time).
The function takes daylight saving time and historical timezone changes at the specified date and time into account.
"#,
    syntax: r#"timezone_offset(datetime)"#,
    arguments: r#"- `datetime` — `DateTime` value to get the timezone offset for. [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the offset from UTC in seconds [`Int32`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_datetime('2021-04-21 10:20:30', 'America/New_York') AS Time,
toTypeName(Time) AS Type,
timezone_offset(Time) AS Offset_in_seconds,
(Offset_in_seconds / 3600) AS Offset_in_hours;
```

```response title=Response
┌────────────────Time─┬─Type─────────────────────────┬─Offset_in_seconds─┬─Offset_in_hours─┐
│ 2021-04-21 10:20:30 │ DateTime('America/New_York') │            -14400 │              -4 │
└─────────────────────┴──────────────────────────────┴───────────────────┴─────────────────┘
```
"#,
    introduced_in: r#"21.6.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOBFLOAT16_81B78273: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type BFloat16.
Throws an exception in case of an error.

See also:
- [`to_bfloat16_or_zero`](#to_bfloat16_or_zero).
- [`to_bfloat16_or_null`](#to_bfloat16_or_null).
"#,
    syntax: r#"to_bfloat16(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 16-bit brain-float value. [`BFloat16`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
to_bfloat16(to_float32(42.7)),
to_bfloat16(to_float32('42.7')),
to_bfloat16('42.7')
FORMAT one_field_per_line;
```

```response title=Response
to_bfloat16(to_float32(42.7)): 42.5
to_bfloat16(t⋯32('42.7')):    42.5
to_bfloat16('42.7'):          42.5
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOBFLOAT16ORNULL_E82134B5: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a String input value to a value of type BFloat16.
If the string does not represent a floating point value, the function returns NULL.

Supported arguments:
- String representations of numeric values.

Unsupported arguments (return `NULL`):
- String representations of binary and hexadecimal values.
- Numeric values.

:::note
The function allows a silent loss of precision while converting from the string representation.
:::

See also:
- [`to_bfloat16`](#to_bfloat16).
- [`to_bfloat16_or_zero`](#to_bfloat16_or_zero).
"#,
    syntax: r#"to_bfloat16_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Reurns a 16-bit brain-float value, otherwise `NULL`. [`BFloat16`](/reference/data-types/float) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_bfloat16_or_null('0x5E'), -- unsupported arguments
       to_bfloat16_or_null('12.3'), -- typical use
       to_bfloat16_or_null('12.3456789') -- silent loss of precision
```

```response title=Response
\N
12.25
12.3125
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOBFLOAT16ORZERO_5F182B87: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a String input value to a value of type BFloat16.
If the string does not represent a floating point value, the function returns zero.

Supported arguments:
- String representations of numeric values.

Unsupported arguments (return `0`):
- String representations of binary and hexadecimal values.
- Numeric values.

:::note
The function allows a silent loss of precision while converting from the string representation.
:::

See also:
- [`to_bfloat16`](#to_bfloat16).
- [`to_bfloat16_or_null`](#to_bfloat16_or_null).
"#,
    syntax: r#"to_bfloat16_or_zero(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 16-bit brain-float value, otherwise `0`. [`BFloat16`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_bfloat16_or_zero('0x5E'), -- unsupported arguments
       to_bfloat16_or_zero('12.3'), -- typical use
       to_bfloat16_or_zero('12.3456789') -- silent loss of precision
```

```response title=Response
0
12.25
12.3125
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOBOOL_93C11866: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type Bool.
"#,
    syntax: r#"to_bool(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string. For strings, accepts 'true' or 'false' (case-insensitive). [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string) or [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns `true` or `false` based on evaluation of the argument. [`Bool`](/reference/data-types/boolean)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_bool(to_uint8(1)),
    to_bool(to_int8(-1)),
    to_bool(to_float32(1.01)),
    to_bool('true'),
    to_bool('false'),
    to_bool('FALSE')
FORMAT one_field_per_line
```

```response title=Response
to_bool(to_uint8(1)):      true
to_bool(to_int8(-1)):      true
to_bool(to_float32(1.01)): true
to_bool('true'):          true
to_bool('false'):         false
to_bool('FALSE'):         false
```
"#,
    introduced_in: r#"22.2.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATE_90908BA7: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to type [`Date`](/reference/data-types/date).
Supports conversion from String, FixedString, DateTime, or numeric types.
"#,
    syntax: r#"to_date(x)"#,
    arguments: r#"- `x` — Input value to convert. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring) or [`DateTime`](/reference/data-types/datetime) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns the converted input value. [`Date`](/reference/data-types/date)"#,
    examples: r#"**String to Date conversion**

```sql title=Query
SELECT to_date('2025-04-15')
```

```response title=Response
2025-04-15
```

**DateTime to Date conversion**

```sql title=Query
SELECT to_date(to_datetime('2025-04-15 10:30:00'))
```

```response title=Response
2025-04-15
```

**Integer to Date conversion**

```sql title=Query
SELECT to_date(20297)
```

```response title=Response
2025-07-28
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATE32_530CD984: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts the argument to the [Date32](/reference/data-types/date32) data type.
If the value is outside the `[0000-01-01, 9999-12-31]` range, `to_date32` returns the border values supported by [Date32](/reference/data-types/date32).
If the argument is of type [`Date`](/reference/data-types/date), it's bounds are taken into account.
"#,
    syntax: r#"to_date32(expr)"#,
    arguments: r#"- `expr` — The value to convert. [`String`](/reference/data-types/string) or [`UInt32`](/reference/data-types/int-uint) or [`Date`](/reference/data-types/date)"#,
    parameters: r#""#,
    returned_value: r#"Returns a calendar date. [`Date32`](/reference/data-types/date32)"#,
    examples: r#"**Within range**

```sql title=Query
SELECT to_date32('2025-01-01') AS value, toTypeName(value)
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
value:           2025-01-01
toTypeName(value): Date32
```

**Before 1900**

```sql title=Query
SELECT to_date32('1899-01-01') AS value, toTypeName(value)
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
value:           1899-01-01
toTypeName(value): Date32
```
"#,
    introduced_in: r#"21.9.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATE32ORDEFAULT_259F2A5E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts the argument to the [Date32](/reference/data-types/date32) data type. If the argument cannot be converted, which includes a numeric value outside of the range of [Date32](/reference/data-types/date32), the function returns a default value which is either the second argument (if specified), or otherwise `1900-01-01`, the historical default value of [Date32](/reference/data-types/date32) (not its lower boundary, which is `0000-01-01`). If the argument has [Date](/reference/data-types/date) type, its borders are taken into account.

Note that, unlike [to_date32](#to_date32), this function does not saturate an out-of-range numeric argument to the boundaries of [Date32](/reference/data-types/date32); such an argument is treated as unconvertible.
"#,
    syntax: r#"to_date32_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`Date32`](/reference/data-types/date32)"#,
    parameters: r#""#,
    returned_value: r#"Value of type Date32 if successful, otherwise returns the default value if passed or 1900-01-01 if not. [`Date32`](/reference/data-types/date32)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_date32_or_default('1930-01-01', to_date32('2020-01-01'))
```

```response title=Response
1930-01-01
```

**Failed conversion**

```sql title=Query
SELECT to_date32_or_default('xx1930-01-01', to_date32('2020-01-01'))
```

```response title=Response
2020-01-01
```

**Out-of-range number**

```sql title=Query
SELECT to_date32_or_default(to_uint64(18446744073709551615), to_date32('2020-01-01'))
```

```response title=Response
2020-01-01
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATE32ORNULL_276BAD09: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type Date32 but returns `NULL` if an invalid argument is received.
The same as [`to_date32`](#to_date32) but returns `NULL` if an invalid argument is received.
"#,
    syntax: r#"to_date32_or_null(x)"#,
    arguments: r#"- `x` — A string representation of a date. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Date32 value if successful, otherwise `NULL`. [`Date32`](/reference/data-types/date32) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_date32_or_null('2025-01-01'), to_date32_or_null('invalid')
```

```response title=Response
┌─to_date32_or_null('2025-01-01')─┬─to_date32_or_null('invalid')─┐
│                   2025-01-01 │                      ᴺᵁᴸᴸ │
└──────────────────────────────┴───────────────────────────┘
```
"#,
    introduced_in: r#"21.9.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATE32ORZERO_C042AEF4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Date32](/reference/data-types/date32) but returns the default value `1900-01-01` if an invalid argument is received.
The same as [to_date32](#to_date32) but returns `1900-01-01` if an invalid argument is received.
Note that `1900-01-01` is a historical default value for invalid input, not the lower boundary of [Date32](/reference/data-types/date32), which is `0000-01-01`.

See also:
- [`to_date32`](#to_date32)
- [`to_date32_or_null`](#to_date32_or_null)
- [`to_date32_or_default`](#to_date32_or_default)
"#,
    syntax: r#"to_date32_or_zero(x)"#,
    arguments: r#"- `x` — A string representation of a date. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Date32 value if successful, otherwise the historical default value for invalid input (`1900-01-01`). [`Date32`](/reference/data-types/date32)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_date32_or_zero('2025-01-01'), to_date32_or_zero('')
```

```response title=Response
┌─to_date32_or_zero('2025-01-01')─┬─to_date32_or_zero('')─┐
│                   2025-01-01 │         1900-01-01 │
└──────────────────────────────┴────────────────────┘
```
"#,
    introduced_in: r#"21.9.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATEORDEFAULT_9B728E56: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [to_date](#to_date) but if unsuccessful, returns a default value which is either the second argument (if specified), or otherwise the lower boundary of [Date](/reference/data-types/date).
"#,
    syntax: r#"to_date_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`Date`](/reference/data-types/date)"#,
    parameters: r#""#,
    returned_value: r#"Value of type Date if successful, otherwise returns the default value if passed or 1970-01-01 if not. [`Date`](/reference/data-types/date)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_date_or_default('2022-12-30')
```

```response title=Response
2022-12-30
```

**Failed conversion**

```sql title=Query
SELECT to_date_or_default('', CAST('2023-01-01', 'Date'))
```

```response title=Response
2023-01-01
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATEORNULL_5FC7E97A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type `Date` but returns `NULL` if an invalid argument is received.
The same as [`to_date`](#to_date) but returns `NULL` if an invalid argument is received.
An integer argument is interpreted the same way as by `to_date` (a number of days since 1970-01-01 if it does not exceed 65535, a Unix timestamp otherwise), and produces `NULL` if it is out of range of the `Date` type.
"#,
    syntax: r#"to_date_or_null(x)"#,
    arguments: r#"- `x` — A string representation of a date, or an integer number of days or a Unix timestamp. [`String`](/reference/data-types/string) or [`(U)Int8/16/32/64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Date value if successful, otherwise `NULL`. [`Date`](/reference/data-types/date) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_date_or_null('2025-12-30'), to_date_or_null('invalid')
```

```response title=Response
┌─to_date_or_null('2025-12-30')─┬─to_date_or_null('invalid')─┐
│                 2025-12-30 │                    ᴺᵁᴸᴸ │
└────────────────────────────┴─────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATEORZERO_56AD5AEF: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Date`](/reference/data-types/date) but returns the lower boundary of [`Date`](/reference/data-types/date) if an invalid argument is received.
The same as [to_date](#to_date) but returns lower boundary of [`Date`](/reference/data-types/date) if an invalid argument is received.

See also:
- [`to_date`](#to_date)
- [`to_date_or_null`](#to_date_or_null)
- [`to_date_or_default`](#to_date_or_default)
"#,
    syntax: r#"to_date_or_zero(x)"#,
    arguments: r#"- `x` — A string representation of a date. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Date value if successful, otherwise the lower boundary of Date (`1970-01-01`). [`Date`](/reference/data-types/date)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_date_or_zero('2025-12-30'), to_date_or_zero('')
```

```response title=Response
┌─to_date_or_zero('2025-12-30')─┬─to_date_or_zero('')─┐
│                 2025-12-30 │       1970-01-01 │
└────────────────────────────┴──────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATETIME_35824CC1: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to type [DateTime](/reference/data-types/datetime).

:::note
If `expr` is a number, it is interpreted as the number of seconds since the beginning of the Unix Epoch (as Unix timestamp).
If `expr` is a [String](/reference/data-types/string), it may be interpreted as a Unix timestamp or as a string representation of date / date with time.
Thus, parsing of short numbers' string representations (up to 4 digits) is explicitly disabled due to ambiguity, e.g. a string `'1999'` may be both a year (an incomplete string representation of Date / DateTime) or a unix timestamp. Longer numeric strings are allowed.
:::
"#,
    syntax: r#"to_datetime(expr[, time_zone])"#,
    arguments: r#"- `expr` — The value. [`String`](/reference/data-types/string) or [`Int`](/reference/data-types/int-uint) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)
- `time_zone` — Time zone. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a date time. [`DateTime`](/reference/data-types/datetime)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_datetime('2025-01-01 00:00:00'), to_datetime(1735689600, 'UTC')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_datetime('2025-01-01 00:00:00'): 2025-01-01 00:00:00
to_datetime(1735689600, 'UTC'):     2025-01-01 00:00:00
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATETIME32_BDFF6404: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to type `DateTime`.
Supports conversion from `String`, `FixedString`, `Date`, `Date32`, `Time`, `DateTime`, `DateTime64`, or numeric types (`(U)Int8`, `(U)Int16`, `(U)Int32`, `(U)Int64`, `BFloat16`, `Float32`, `Float64`). `Decimal` and `Time64` values are not supported and result in an exception; the `Time` type and wide integer types such as `(U)Int128`/`(U)Int256` wrap around instead of saturating.
`DateTime32` is an alias of `DateTime` and supports dates from `1970-01-01 00:00:00` to `2106-02-07 06:28:15`.
When converting from a string or from one of the saturating numeric types listed above, values outside of this range are saturated to the range boundaries. Non-finite floating-point values (`NaN`, `inf`, `-inf`) cannot be converted and result in an exception.
Conversions from other date and time types such as `Date32` or `DateTime64` follow the `date_time_overflow_behavior` setting: the default `ignore` mode may produce wrapped-around values, `saturate` clamps them to the range boundaries, and `throw` throws an exception.
"#,
    syntax: r#"to_datetime32(x[, timezone])"#,
    arguments: r#"- `x` — Input value to convert. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`BFloat16`](/reference/data-types/float) or [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`Time`](/reference/data-types/time) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `timezone` — Optional. Timezone for the returned `DateTime` value. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the converted input value. [`DateTime`](/reference/data-types/datetime)"#,
    examples: r#"**From a string**

```sql title=Query
SELECT to_datetime32('2025-01-01 00:00:00') AS value, toTypeName(value);
```

```response title=Response
┌───────────────value─┬─toTypeName(value)─┐
│ 2025-01-01 00:00:00 │ DateTime          │
└─────────────────────┴───────────────────┘
```

**From a Unix timestamp**

```sql title=Query
SELECT to_datetime32(1735689600, 'UTC') AS value, toTypeName(value);
```

```response title=Response
┌───────────────value─┬─toTypeName(value)─┐
│ 2025-01-01 00:00:00 │ DateTime('UTC')   │
└─────────────────────┴───────────────────┘
```

**With a timezone**

```sql title=Query
SELECT to_datetime32('2025-01-01 00:00:00', 'Asia/Istanbul') AS value, toTypeName(value);
```

```response title=Response
┌───────────────value─┬─toTypeName(value)─────────┐
│ 2025-01-01 00:00:00 │ DateTime('Asia/Istanbul') │
└─────────────────────┴───────────────────────────┘
```
"#,
    introduced_in: r#"20.9.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATETIME64_E2C06BA8: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`DateTime64`](/reference/data-types/datetime64).
"#,
    syntax: r#"to_datetime64(expr, scale[, timezone])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `scale` — Tick size (precision): 10^(-scale) seconds. [`UInt8`](/reference/data-types/int-uint)
- `timezone` — Optional. Time zone for the specified `DateTime64` object. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a calendar date and time of day, with sub-second precision. [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**The value is within the range**

```sql title=Query
SELECT to_datetime64('2025-01-01 00:00:00.000', 3) AS value, toTypeName(value);
```

```response title=Response
┌───────────────────value─┬─toTypeName(to_datetime64('2025-01-01 00:00:00.000', 3))─┐
│ 2025-01-01 00:00:00.000 │ DateTime64(3)                                          │
└─────────────────────────┴────────────────────────────────────────────────────────┘
```

**As decimal with precision**

```sql title=Query
SELECT to_datetime64(1546300800.000, 3) AS value, toTypeName(value);
-- Without the decimal point the value is still treated as Unix Timestamp in seconds
SELECT to_datetime64(1546300800000, 3) AS value, toTypeName(value);
```

```response title=Response
┌───────────────────value─┬─toTypeName(to_datetime64(1546300800000, 3))─┐
│ 2282-12-31 00:00:00.000 │ DateTime64(3)                              │
└─────────────────────────┴────────────────────────────────────────────┘
```

**With timezone**

```sql title=Query
SELECT to_datetime64('2025-01-01 00:00:00', 3, 'Asia/Istanbul') AS value, toTypeName(value);
```

```response title=Response
┌───────────────────value─┬─toTypeName(to_datetime64('2025-01-01 00:00:00', 3, 'Asia/Istanbul'))─┐
│ 2025-01-01 00:00:00.000 │ DateTime64(3, 'Asia/Istanbul')                                      │
└─────────────────────────┴─────────────────────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATETIME64ORDEFAULT_B9374F77: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [to_datetime64](#to_datetime64), this function converts an input value to a value of type [DateTime64](/reference/data-types/datetime64),
but returns either the default value of [DateTime64](/reference/data-types/datetime64)
or the provided default if an invalid argument is received.
"#,
    syntax: r#"to_datetime64_or_default(expr, scale[, timezone, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `scale` — Tick size (precision): 10^-precision seconds. [`UInt8`](/reference/data-types/int-uint)
- `timezone` — Optional. Time zone. [`String`](/reference/data-types/string)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Value of type DateTime64 if successful, otherwise returns the default value if passed or 1970-01-01 00:00:00.000 if not. [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_datetime64_or_default('1976-10-18 00:00:00.30', 3)
```

```response title=Response
1976-10-18 00:00:00.300
```

**Failed conversion**

```sql title=Query
SELECT to_datetime64_or_default('1976-10-18 00:00:00 30', 3, 'UTC', to_datetime64('2001-01-01 00:00:00.00',3))
```

```response title=Response
2000-12-31 23:00:00.000
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATETIME64ORNULL_9F947FEB: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type `DateTime64` but returns `NULL` if an invalid argument is received.
The same as `to_datetime64` but returns `NULL` if an invalid argument is received.
An integer argument is interpreted as a Unix timestamp in whole seconds and produces `NULL` if it is out of range of the `DateTime64` type.
"#,
    syntax: r#"to_datetime64_or_null(x[, precision[, timezone]])"#,
    arguments: r#"- `x` — A string representation of a date with time and subsecond precision, or an integer Unix timestamp. [`String`](/reference/data-types/string) or [`(U)Int8/16/32/64`](/reference/data-types/int-uint)
- `precision` — Optional. The subsecond precision of the returned value. [`UInt8`](/reference/data-types/int-uint)
- `timezone` — Optional. Time zone of the returned value. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a DateTime64 value if successful, otherwise `NULL`. [`DateTime64`](/reference/data-types/datetime64) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_datetime64_or_null('2025-12-30 13:44:17.123'), to_datetime64_or_null('invalid')
```

```response title=Response
┌─to_datetime64_or_null('2025-12-30 13:44:17.123')─┬─to_datetime64_or_null('invalid')─┐
│                       2025-12-30 13:44:17.123 │                          ᴺᵁᴸᴸ │
└───────────────────────────────────────────────┴───────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATETIME64ORZERO_03A86E73: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [DateTime64](/reference/data-types/datetime64) but returns the lower boundary of [DateTime64](/reference/data-types/datetime64) if an invalid argument is received.
The same as [to_datetime64](#to_datetime64) but returns lower boundary of [DateTime64](/reference/data-types/datetime64) if an invalid argument is received.

See also:
- [to_datetime64](#to_datetime64).
- [to_datetime64_or_null](#to_datetime64_or_null).
- [to_datetime64_or_default](#to_datetime64_or_default).
"#,
    syntax: r#"to_datetime64_or_zero(x)"#,
    arguments: r#"- `x` — A string representation of a date with time and subsecond precision. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a DateTime64 value if successful, otherwise the lower boundary of DateTime64 (`1970-01-01 00:00:00.000`). [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_datetime64_or_zero('2025-12-30 13:44:17.123'), to_datetime64_or_zero('invalid')
```

```response title=Response
┌─to_datetime64_or_zero('2025-12-30 13:44:17.123')─┬─to_datetime64_or_zero('invalid')─┐
│                       2025-12-30 13:44:17.123 │       1970-01-01 00:00:00.000 │
└───────────────────────────────────────────────┴───────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATETIMEORDEFAULT_FCB57DCA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [to_datetime](#to_datetime) but if unsuccessful, returns a default value which is either the third argument (if specified), or otherwise the lower boundary of [DateTime](/reference/data-types/datetime).
"#,
    syntax: r#"to_datetime_or_default(expr[, timezone, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `timezone` — Optional. Time zone. [`String`](/reference/data-types/string)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`DateTime`](/reference/data-types/datetime)"#,
    parameters: r#""#,
    returned_value: r#"Value of type DateTime if successful, otherwise returns the default value if passed or 1970-01-01 00:00:00 if not. [`DateTime`](/reference/data-types/datetime)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_datetime_or_default('2022-12-30 13:44:17')
```

```response title=Response
2022-12-30 13:44:17
```

**Failed conversion**

```sql title=Query
SELECT to_datetime_or_default('', 'UTC', CAST('2023-01-01', 'DateTime(\'UTC\')'))
```

```response title=Response
2023-01-01 00:00:00
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATETIMEORNULL_8C9F9BA3: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type `DateTime` but returns `NULL` if an invalid argument is received.
The same as [`to_datetime`](#to_datetime) but returns `NULL` if an invalid argument is received.
An integer argument is interpreted as a Unix timestamp and produces `NULL` if it is out of range of the `DateTime` type.
"#,
    syntax: r#"to_datetime_or_null(x[, timezone])"#,
    arguments: r#"- `x` — A string representation of a date with time, or an integer Unix timestamp. [`String`](/reference/data-types/string) or [`(U)Int8/16/32/64`](/reference/data-types/int-uint)
- `timezone` — Optional. Time zone of the returned value. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a `DateTime` value if successful, otherwise `NULL`. [`DateTime`](/reference/data-types/datetime) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_datetime_or_null('2025-12-30 13:44:17'), to_datetime_or_null('invalid')
```

```response title=Response
┌─to_datetime_or_null('2025-12-30 13:44:17')─┬─to_datetime_or_null('invalid')─┐
│                     2025-12-30 13:44:17 │                        ᴺᵁᴸᴸ │
└─────────────────────────────────────────┴─────────────────────────────┘
```

**Integer argument with a time zone**

```sql title=Query
SELECT to_datetime_or_null(1583851242, 'Asia/Shanghai'), to_datetime_or_null(4294967296)
```

```response title=Response
┌─to_datetime_or_null(1583851242, 'Asia/Shanghai')─┬─to_datetime_or_null(4294967296)─┐
│                           2020-03-10 22:40:42 │                         ᴺᵁᴸᴸ │
└───────────────────────────────────────────────┴──────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODATETIMEORZERO_320117D0: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [DateTime](/reference/data-types/datetime) but returns the lower boundary of [DateTime](/reference/data-types/datetime) if an invalid argument is received.
The same as [to_datetime](#to_datetime) but returns lower boundary of [DateTime](/reference/data-types/datetime) if an invalid argument is received.
"#,
    syntax: r#"to_datetime_or_zero(x)"#,
    arguments: r#"- `x` — A string representation of a date with time. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a DateTime value if successful, otherwise the lower boundary of DateTime (`1970-01-01 00:00:00`). [`DateTime`](/reference/data-types/datetime)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_datetime_or_zero('2025-12-30 13:44:17'), to_datetime_or_zero('invalid')
```

```response title=Response
┌─to_datetime_or_zero('2025-12-30 13:44:17')─┬─to_datetime_or_zero('invalid')─┐
│                     2025-12-30 13:44:17 │         1970-01-01 00:00:00 │
└─────────────────────────────────────────┴─────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODAY_C5E7DFAF: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the current date at moment of query analysis. Same as `to_date(now())`."#,
    syntax: r#"today()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Returns the current date [`Date`](/reference/data-types/date)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT today() AS today, curdate() AS curdate, current_date() AS current_date FORMAT Pretty
```

```response title=Response
┏━━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━━━━┓
┃      today ┃    curdate ┃ current_date ┃
┡━━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━━━━┩
│ 2025-03-03 │ 2025-03-03 │   2025-03-03 │
└────────────┴────────────┴──────────────┘
```

**SQL standard syntax without parentheses**

```sql title=Query
SELECT TODAY, CURDATE,CURRENT_DATE
```

```response title=Response
┏━━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━━━━┓
┃      TODAY ┃    CURDATE ┃ CURRENT_DATE ┃
┡━━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━━━━┩
│ 2025-03-04 │ 2025-03-04 │   2025-03-04 │
└────────────┴────────────┴──────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_TODAYOFMONTH_B0ABAB69: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the day of the month (1-31) of a `Date` or `DateTime`.
"#,
    syntax: r#"day_of_month(datetime)"#,
    arguments: r#"- `datetime` — Date or date with time to get the day of month from. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the day of the month of the given date/time [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT day_of_month(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─day_of_month(to_datetime('2023-04-21 10:20:30'))─┐
│                                              21 │
└─────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODAYOFWEEK_80F3CFA0: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the number of the day within the week of a `Date` or `DateTime` value.

The two-argument form of `day_of_week()` enables you to specify whether the week starts on Monday or Sunday,
and whether the return value should be in the range from 0 to 6 or 1 to 7.

| Mode | First day of week | Range                                          |
|------|-------------------|------------------------------------------------|
| 0    | Monday            | 1-7: Monday = 1, Tuesday = 2, ..., Sunday = 7  |
| 1    | Monday            | 0-6: Monday = 0, Tuesday = 1, ..., Sunday = 6  |
| 2    | Sunday            | 0-6: Sunday = 0, Monday = 1, ..., Saturday = 6 |
| 3    | Sunday            | 1-7: Sunday = 1, Monday = 2, ..., Saturday = 7 |
"#,
    syntax: r#"day_of_week(datetime[, mode[, timezone]])"#,
    arguments: r#"- `datetime` — Date or date with time to get the day of week from. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `mode` — Optional. Integer specifying the week mode (0-3). Defaults to 0 if omitted. [`UInt8`](/reference/data-types/int-uint)
- `timezone` — Optional. Timezone to use for the conversion. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the day of the week for the given `Date` or `DateTime` [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
-- The following date is April 21, 2023, which was a Friday:
SELECT
    day_of_week(to_datetime('2023-04-21')),
    day_of_week(to_datetime('2023-04-21'), 1)
```

```response title=Response
┌─day_of_week(to_datetime('2023-04-21'))─┬─day_of_week(to_datetime('2023-04-21'), 1)─┐
│                                     5 │                                        4 │
└───────────────────────────────────────┴──────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODAYOFYEAR_A39E60F5: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the number of the day within the year (1-366) of a `Date` or `DateTime` value.
"#,
    syntax: r#"day_of_year(datetime)"#,
    arguments: r#"- `datetime` — Date or date with time to get the day of year from. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the day of the year of the given Date or DateTime [`UInt16`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT day_of_year(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─day_of_year(to_datetime('2023-04-21 10:20:30'))─┐
│                                            111 │
└────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"18.4.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL128_2129BE7D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Decimal(38, S)`](/reference/data-types/decimal) with scale of `S`.
Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments:
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values, e.g. `SELECT to_decimal128('0xc0fe', 1);`.

:::note
An overflow can occur if the value of `expr` exceeds the bounds of `Decimal128`:`(-1*10^(38 - S), 1*10^(38 - S))`.
Excessive digits in a fraction are discarded (not rounded).
Excessive digits in the integer part will lead to an exception.
:::

:::warning
Conversions drop extra digits and could operate in an unexpected way when working with Float32/Float64 inputs as the operations are performed using floating point instructions.
For example: `to_decimal128(1.15, 2)` is equal to `1.14` because 1.15 * 100 in floating point is 114.99.
You can use a String input so the operations use the underlying integer type: `to_decimal128('1.15', 2) = 1.15`
:::
"#,
    syntax: r#"to_decimal128(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 38, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type `Decimal(38, S)` [`Decimal128(S)`](/reference/data-types/decimal)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_decimal128(99, 1) AS a, toTypeName(a) AS type_a,
    to_decimal128(99.67, 2) AS b, toTypeName(b) AS type_b,
    to_decimal128('99.67', 3) AS c, toTypeName(c) AS type_c
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
a:      99
type_a: Decimal(38, 1)
b:      99.67
type_b: Decimal(38, 2)
c:      99.67
type_c: Decimal(38, 3)
```
"#,
    introduced_in: r#"18.12.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL128ORDEFAULT_573F1D82: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_decimal128`](#to_decimal128), this function converts an input value to a value of type [Decimal(38, S)](/reference/data-types/decimal) but returns the default value in case of an error.
"#,
    syntax: r#"to_decimal128_or_default(expr, S[, default])"#,
    arguments: r#"- `expr` — A String representation of a number. [`String`](/reference/data-types/string)
- `S` — Scale parameter between 0 and 38, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)
- `default` — Optional. The default value to return if parsing to type Decimal128(S) is unsuccessful. [`Decimal128(S)`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Value of type Decimal(38, S) if successful, otherwise returns the default value if passed or 0 if not. [`Decimal128(S)`](/reference/data-types/decimal)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_decimal128_or_default(to_string(1/42), 18)
```

```response title=Response
0.023809523809523808
```

**Failed conversion**

```sql title=Query
SELECT to_decimal128_or_default('Inf', 0, CAST('-1', 'Decimal128(0)'))
```

```response title=Response
-1
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL128ORNULL_B72DB85C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Decimal(38, S)`](/reference/data-types/decimal) but returns `NULL` in case of an error.
Like [`to_decimal128`](#to_decimal128) but returns `NULL` instead of throwing an exception on conversion errors.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments (return `NULL`):
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values.
- Values that exceed the bounds of `Decimal128`:`(-1*10^(38 - S), 1*10^(38 - S))`.

See also:
- [`to_decimal128`](#to_decimal128).
- [`to_decimal128_or_zero`](#to_decimal128_or_zero).
- [`to_decimal128_or_default`](#to_decimal128_or_default).
"#,
    syntax: r#"to_decimal128_or_null(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 38, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Decimal(38, S) value if successful, otherwise `NULL`. [`Decimal128(S)`](/reference/data-types/decimal) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_decimal128_or_null('42.7', 2), to_decimal128_or_null('invalid', 2)
```

```response title=Response
┌─to_decimal128_or_null('42.7', 2)─┬─to_decimal128_or_null('invalid', 2)─┐
│                         42.70 │                             ᴺᵁᴸᴸ │
└───────────────────────────────┴──────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL128ORZERO_042FA698: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Decimal(38, S)](/reference/data-types/decimal) but returns `0` in case of an error.
Like [`to_decimal128`](#to_decimal128) but returns `0` instead of throwing an exception on conversion errors.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments (return `0`):
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values.

:::note
If the input value exceeds the bounds of `Decimal128`:`(-1*10^(38 - S), 1*10^(38 - S))`, the function returns `0`.
:::
"#,
    syntax: r#"to_decimal128_or_zero(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 38, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Decimal(38, S) value if successful, otherwise `0`. [`Decimal128(S)`](/reference/data-types/decimal)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT to_decimal128_or_zero('42.7', 2), to_decimal128_or_zero('invalid', 2)
```

```response title=Response
┌─to_decimal128_or_zero('42.7', 2)─┬─to_decimal128_or_zero('invalid', 2)─┐
│                         42.70 │                             0.00 │
└───────────────────────────────┴──────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL256_37A460F2: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Decimal(76, S)`](/reference/data-types/decimal) with scale of `S`. Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments:
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values, e.g. `SELECT to_decimal256('0xc0fe', 1);`.

:::note
An overflow can occur if the value of `expr` exceeds the bounds of `Decimal256`:`(-1*10^(76 - S), 1*10^(76 - S))`.
Excessive digits in a fraction are discarded (not rounded).
Excessive digits in the integer part will lead to an exception.
:::

:::warning
Conversions drop extra digits and could operate in an unexpected way when working with Float32/Float64 inputs as the operations are performed using floating point instructions.
For example: `to_decimal256(1.15, 2)` is equal to `1.14` because 1.15 * 100 in floating point is 114.99.
You can use a String input so the operations use the underlying integer type: `to_decimal256('1.15', 2) = 1.15`
:::
"#,
    syntax: r#"to_decimal256(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 76, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type `Decimal(76, S)`. [`Decimal256(S)`](/reference/data-types/decimal)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_decimal256(99, 1) AS a, toTypeName(a) AS type_a,
    to_decimal256(99.67, 2) AS b, toTypeName(b) AS type_b,
    to_decimal256('99.67', 3) AS c, toTypeName(c) AS type_c
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
a:      99
type_a: Decimal(76, 1)
b:      99.67
type_b: Decimal(76, 2)
c:      99.67
type_c: Decimal(76, 3)
```
"#,
    introduced_in: r#"20.8.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL256ORDEFAULT_8CB139C5: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_decimal256`](#to_decimal256), this function converts an input value to a value of type [Decimal(76, S)](/reference/data-types/decimal) but returns the default value in case of an error.
"#,
    syntax: r#"to_decimal256_or_default(expr, S[, default])"#,
    arguments: r#"- `expr` — A String representation of a number. [`String`](/reference/data-types/string)
- `S` — Scale parameter between 0 and 76, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)
- `default` — Optional. The default value to return if parsing to type Decimal256(S) is unsuccessful. [`Decimal256(S)`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Value of type Decimal(76, S) if successful, otherwise returns the default value if passed or 0 if not. [`Decimal256(S)`](/reference/data-types/decimal)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_decimal256_or_default(to_string(1/42), 76)
```

```response title=Response
0.023809523809523808
```

**Failed conversion**

```sql title=Query
SELECT to_decimal256_or_default('Inf', 0, CAST('-1', 'Decimal256(0)'))
```

```response title=Response
-1
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL256ORNULL_D3A055BF: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Decimal(76, S)`](/reference/data-types/decimal) but returns `NULL` in case of an error.
Like [`to_decimal256`](#to_decimal256) but returns `NULL` instead of throwing an exception on conversion errors.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments (return `NULL`):
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values.
- Values that exceed the bounds of `Decimal256`: `(-1 * 10^(76 - S), 1 * 10^(76 - S))`.

See also:
- [`to_decimal256`](#to_decimal256).
- [`to_decimal256_or_zero`](#to_decimal256_or_zero).
- [`to_decimal256_or_default`](#to_decimal256_or_default).
"#,
    syntax: r#"to_decimal256_or_null(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 76, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Decimal(76, S) value if successful, otherwise `NULL`. [`Decimal256(S)`](/reference/data-types/decimal) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_decimal256_or_null('42.7', 2), to_decimal256_or_null('invalid', 2)
```

```response title=Response
┌─to_decimal256_or_null('42.7', 2)─┬─to_decimal256_or_null('invalid', 2)─┐
│                         42.70 │                             ᴺᵁᴸᴸ │
└───────────────────────────────┴──────────────────────────────────┘
```
"#,
    introduced_in: r#"20.8.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL256ORZERO_B6DFFA8C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Decimal(76, S)](/reference/data-types/decimal) but returns `0` in case of an error.
Like [`to_decimal256`](#to_decimal256) but returns `0` instead of throwing an exception on conversion errors.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments (return `0`):
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values.

:::note
If the input value exceeds the bounds of `Decimal256`:`(-1*10^(76 - S), 1*10^(76 - S))`, the function returns `0`.
:::

See also:
- [`to_decimal256`](#to_decimal256).
- [`to_decimal256_or_null`](#to_decimal256_or_null).
- [`to_decimal256_or_default`](#to_decimal256_or_default).
"#,
    syntax: r#"to_decimal256_or_zero(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 76, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Decimal(76, S) value if successful, otherwise `0`. [`Decimal256(S)`](/reference/data-types/decimal)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_decimal256_or_zero('42.7', 2), to_decimal256_or_zero('invalid', 2)
```

```response title=Response
┌─to_decimal256_or_zero('42.7', 2)─┬─to_decimal256_or_zero('invalid', 2)─┐
│                         42.70 │                             0.00 │
└───────────────────────────────┴──────────────────────────────────┘
```
"#,
    introduced_in: r#"20.8.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL32_BCA75360: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Decimal(9, S)`](/reference/data-types/decimal) with scale of `S`. Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments:
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values, e.g. `SELECT to_decimal32('0xc0fe', 1);`.

:::note
An overflow can occur if the value of `expr` exceeds the bounds of `Decimal32`:`(-1*10^(9 - S), 1*10^(9 - S))`.
Excessive digits in a fraction are discarded (not rounded).
Excessive digits in the integer part will lead to an exception.
:::

:::warning
Conversions drop extra digits and could operate in an unexpected way when working with Float32/Float64 inputs as the operations are performed using floating point instructions.
For example: `to_decimal32(1.15, 2)` is equal to `1.14` because 1.15 * 100 in floating point is 114.99.
You can use a String input so the operations use the underlying integer type: `to_decimal32('1.15', 2) = 1.15`
:::
"#,
    syntax: r#"to_decimal32(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 9, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type `Decimal(9, S)` [`Decimal32(S)`](/reference/data-types/decimal)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_decimal32(2, 1) AS a, toTypeName(a) AS type_a,
    to_decimal32(4.2, 2) AS b, toTypeName(b) AS type_b,
    to_decimal32('4.2', 3) AS c, toTypeName(c) AS type_c
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
a:      2
type_a: Decimal(9, 1)
b:      4.2
type_b: Decimal(9, 2)
c:      4.2
type_c: Decimal(9, 3)
```
"#,
    introduced_in: r#"18.12.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL32ORDEFAULT_9DCF20C0: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_decimal32`](#to_decimal32), this function converts an input value to a value of type [Decimal(9, S)](/reference/data-types/decimal) but returns the default value in case of an error.
"#,
    syntax: r#"to_decimal32_or_default(expr, S[, default])"#,
    arguments: r#"- `expr` — A String representation of a number. [`String`](/reference/data-types/string)
- `S` — Scale parameter between 0 and 9, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)
- `default` — Optional. The default value to return if parsing to type Decimal32(S) is unsuccessful. [`Decimal32(S)`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Value of type Decimal(9, S) if successful, otherwise returns the default value if passed or 0 if not. [`Decimal32(S)`](/reference/data-types/decimal)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_decimal32_or_default(to_string(0.0001), 5)
```

```response title=Response
0.0001
```

**Failed conversion**

```sql title=Query
SELECT to_decimal32_or_default('Inf', 0, CAST('-1', 'Decimal32(0)'))
```

```response title=Response
-1
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL32ORNULL_D60184C8: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Decimal(9, S)`](/reference/data-types/decimal) but returns `NULL` in case of an error.
Like [`to_decimal32`](#to_decimal32) but returns `NULL` instead of throwing an exception on conversion errors.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments (return `NULL`):
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values.
- Values that exceed the bounds of `Decimal32`:`(-1*10^(9 - S), 1*10^(9 - S))`.

See also:
- [`to_decimal32`](#to_decimal32).
- [`to_decimal32_or_zero`](#to_decimal32_or_zero).
- [`to_decimal32_or_default`](#to_decimal32_or_default).
"#,
    syntax: r#"to_decimal32_or_null(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 9, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Decimal(9, S) value if successful, otherwise `NULL`. [`Decimal32(S)`](/reference/data-types/decimal) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_decimal32_or_null('42.7', 2), to_decimal32_or_null('invalid', 2)
```

```response title=Response
┌─to_decimal32_or_null('42.7', 2)─┬─to_decimal32_or_null('invalid', 2)─┐
│                        42.70 │                            ᴺᵁᴸᴸ │
└──────────────────────────────┴─────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL32ORZERO_3BA66B94: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Decimal(9, S)](/reference/data-types/decimal) but returns `0` in case of an error.
Like [`to_decimal32`](#to_decimal32) but returns `0` instead of throwing an exception on conversion errors.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments (return `0`):
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values.

:::note
If the input value exceeds the bounds of `Decimal32`:`(-1*10^(9 - S), 1*10^(9 - S))`, the function returns `0`.
:::
"#,
    syntax: r#"to_decimal32_or_zero(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 9, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Decimal(9, S) value if successful, otherwise `0`. [`Decimal32(S)`](/reference/data-types/decimal)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_decimal32_or_zero('42.7', 2), to_decimal32_or_zero('invalid', 2)
```

```response title=Response
┌─to_decimal32_or_zero('42.7', 2)─┬─to_decimal32_or_zero('invalid', 2)─┐
│                        42.70 │                            0.00 │
└──────────────────────────────┴─────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL64_5F5495BA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Decimal(18, S)`](/reference/data-types/decimal) with scale of `S`.
Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments:
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values, e.g. `SELECT to_decimal64('0xc0fe', 1);`.

:::note
An overflow can occur if the value of `expr` exceeds the bounds of `Decimal64`:`(-1*10^(18 - S), 1*10^(18 - S))`.
Excessive digits in a fraction are discarded (not rounded).
Excessive digits in the integer part will lead to an exception.
:::

:::warning
Conversions drop extra digits and could operate in an unexpected way when working with Float32/Float64 inputs as the operations are performed using floating point instructions.
For example: `to_decimal64(1.15, 2)` is equal to `1.14` because 1.15 * 100 in floating point is 114.99.
You can use a String input so the operations use the underlying integer type: `to_decimal64('1.15', 2) = 1.15`
:::
"#,
    syntax: r#"to_decimal64(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 18, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a decimal value. [`Decimal(18, S)`](/reference/data-types/decimal)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_decimal64(2, 1) AS a, toTypeName(a) AS type_a,
    to_decimal64(4.2, 2) AS b, toTypeName(b) AS type_b,
    to_decimal64('4.2', 3) AS c, toTypeName(c) AS type_c
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
a:      2.0
type_a: Decimal(18, 1)
b:      4.20
type_b: Decimal(18, 2)
c:      4.200
type_c: Decimal(18, 3)
```
"#,
    introduced_in: r#"18.12.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL64ORDEFAULT_53F67C67: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_decimal64`](#to_decimal64), this function converts an input value to a value of type [Decimal(18, S)](/reference/data-types/decimal) but returns the default value in case of an error.
"#,
    syntax: r#"to_decimal64_or_default(expr, S[, default])"#,
    arguments: r#"- `expr` — A String representation of a number. [`String`](/reference/data-types/string)
- `S` — Scale parameter between 0 and 18, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)
- `default` — Optional. The default value to return if parsing to type Decimal64(S) is unsuccessful. [`Decimal64(S)`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Value of type Decimal(18, S) if successful, otherwise returns the default value if passed or 0 if not. [`Decimal64(S)`](/reference/data-types/decimal)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_decimal64_or_default(to_string(0.0001), 18)
```

```response title=Response
0.0001
```

**Failed conversion**

```sql title=Query
SELECT to_decimal64_or_default('Inf', 0, CAST('-1', 'Decimal64(0)'))
```

```response title=Response
-1
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL64ORNULL_F1A614D7: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Decimal(18, S)](/reference/data-types/decimal) but returns `NULL` in case of an error.
Like [`to_decimal64`](#to_decimal64) but returns `NULL` instead of throwing an exception on conversion errors.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments (return `NULL`):
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values.
- Values that exceed the bounds of `Decimal64`:`(-1*10^(18 - S), 1*10^(18 - S))`.

See also:
- [`to_decimal64`](#to_decimal64).
- [`to_decimal64_or_zero`](#to_decimal64_or_zero).
- [`to_decimal64_or_default`](#to_decimal64_or_default).
"#,
    syntax: r#"to_decimal64_or_null(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 18, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Decimal(18, S) value if successful, otherwise `NULL`. [`Decimal64(S)`](/reference/data-types/decimal) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_decimal64_or_null('42.7', 2), to_decimal64_or_null('invalid', 2)
```

```response title=Response
┌─to_decimal64_or_null('42.7', 2)─┬─to_decimal64_or_null('invalid', 2)─┐
│                        42.70 │                            ᴺᵁᴸᴸ │
└──────────────────────────────┴─────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMAL64ORZERO_9C60BF13: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Decimal(18, S)](/reference/data-types/decimal) but returns `0` in case of an error.
Like [`to_decimal64`](#to_decimal64) but returns `0` instead of throwing an exception on conversion errors.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values or string representations of type Float*.

Unsupported arguments (return `0`):
- Values or string representations of Float* values `NaN` and `Inf` (case-insensitive).
- String representations of binary and hexadecimal values.

:::note
If the input value exceeds the bounds of `Decimal64`:`(-1*10^(18 - S), 1*10^(18 - S))`, the function returns `0`.
:::

See also:
- [`to_decimal64`](#to_decimal64).
- [`to_decimal64_or_null`](#to_decimal64_or_null).
- [`to_decimal64_or_default`](#to_decimal64_or_default).
"#,
    syntax: r#"to_decimal64_or_zero(expr, S)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)
- `S` — Scale parameter between 0 and 18, specifying how many digits the fractional part of a number can have. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Decimal(18, S) value if successful, otherwise `0`. [`Decimal64(S)`](/reference/data-types/decimal)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_decimal64_or_zero('42.7', 2), to_decimal64_or_zero('invalid', 2)
```

```response title=Response
┌─to_decimal64_or_zero('42.7', 2)─┬─to_decimal64_or_zero('invalid', 2)─┐
│                        42.70 │                            0.00 │
└──────────────────────────────┴─────────────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TODECIMALSTRING_9CD0AC87: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a numeric value to a String with specified number of fractional digits.

The function rounds the input value to the specified number of decimal places. If the input value has fewer fractional
digits than requested, the result is padded with zeros to achieve the exact number of fractional digits specified.
"#,
    syntax: r#"toDecimalString(number, scale)"#,
    arguments: r#"- `number` — The numeric value to convert to a string. Can be any numeric type (Int, UInt, Float, Decimal). [`Int8`](/reference/data-types/int-uint) or [`Int16`](/reference/data-types/int-uint) or [`Int32`](/reference/data-types/int-uint) or [`Int64`](/reference/data-types/int-uint) or [`UInt8`](/reference/data-types/int-uint) or [`UInt16`](/reference/data-types/int-uint) or [`UInt32`](/reference/data-types/int-uint) or [`UInt64`](/reference/data-types/int-uint) or [`Float32`](/reference/data-types/float) or [`Float64`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)
- `scale` — The number of digits to display in the fractional part. The result will be rounded if necessary. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a String representation of the number with exactly the specified number of fractional digits. [`String`](/reference/data-types/string)"#,
    examples: r#"**Round and format a number**

```sql title=Query
SELECT toDecimalString(2.1456, 2)
```

```response title=Response
┌─toDecimalString(2.1456, 2)─┐
│ 2.15                       │
└────────────────────────────┘
```

**Pad with zeros**

```sql title=Query
SELECT toDecimalString(5, 3)
```

```response title=Response
┌─toDecimalString(5, 3)─┐
│ 5.000                 │
└───────────────────────┘
```

**Different numeric types**

```sql title=Query
SELECT toDecimalString(CAST(123.456 AS Decimal(10,3)), 2) AS decimal_val,
       toDecimalString(CAST(42.7 AS Float32), 4) AS float_val
```

```response title=Response
┌─decimal_val─┬─float_val─┐
│ 123.46      │ 42.7000   │
└─────────────┴───────────┘
```
"#,
    introduced_in: r#"23.3.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFIXEDSTRING_7004BF3D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a [`String`](/reference/data-types/string) argument to a [`FixedString(N)`](/reference/data-types/fixedstring) type (a string of fixed length N).

If the string has fewer bytes than N, it is padded with null bytes to the right.
If the string has more bytes than N, an exception is thrown.
"#,
    syntax: r#"to_fixed_string(s, N)"#,
    arguments: r#"- `s` — String to convert. [`String`](/reference/data-types/string)
- `N` — Length of the resulting FixedString. [`const UInt*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a FixedString of length N. [`FixedString(N)`](/reference/data-types/fixedstring)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_fixed_string('foo', 8) AS s;
```

```response title=Response
┌─s─────────────┐
│ foo\0\0\0\0\0 │
└───────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT16_7B4E21A0: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Float16](/reference/data-types/float) (IEEE 754 binary16 half-precision floating point).
Throws an exception in case of an error.

See also:
- [`to_float16_or_zero`](#to_float16_or_zero).
- [`to_float16_or_null`](#to_float16_or_null).
- [`to_float16_or_default`](#to_float16_or_default).
"#,
    syntax: r#"to_float16(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 16-bit IEEE 754 floating point value. [`Float16`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_float16(1.5),
    to_float16('65504'),
    to_float16('NaN')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_float16(1.5):     1.5
to_float16('65504'): 65504
to_float16('NaN'):   nan
```
"#,
    introduced_in: r#"0.1.12"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT16ORDEFAULT_4C9D38E1: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_float16`](#to_float16), this function converts an input value to a value of type [Float16](/reference/data-types/float) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_float16_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`Float16`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Float16 if successful, otherwise returns the default value if passed or 0 if not. [`Float16`](/reference/data-types/float)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_float16_or_default('8', CAST('0', 'Float16'))
```

```response title=Response
8
```

**Failed conversion**

```sql title=Query
SELECT to_float16_or_default('abc', CAST('0', 'Float16'))
```

```response title=Response
0
```
"#,
    introduced_in: r#"0.1.12"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT16ORNULL_8A1F52C3: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_float16`](#to_float16) but returns `NULL` instead of throwing an exception on conversion errors.

See also:
- [`to_float16`](#to_float16).
- [`to_float16_or_zero`](#to_float16_or_zero).
- [`to_float16_or_default`](#to_float16_or_default).
"#,
    syntax: r#"to_float16_or_null(x)"#,
    arguments: r#"- `x` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 16-bit IEEE 754 floating point value if successful, otherwise `NULL`. [`Float16`](/reference/data-types/float) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_float16_or_null('1.5'),
    to_float16_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_float16_or_null('1.5'): 1.5
to_float16_or_null('abc'): \N
```
"#,
    introduced_in: r#"0.1.12"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT16ORZERO_2F6B94D7: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_float16`](#to_float16) but returns `0` instead of throwing an exception on conversion errors.

See also:
- [`to_float16`](#to_float16).
- [`to_float16_or_null`](#to_float16_or_null).
- [`to_float16_or_default`](#to_float16_or_default).
"#,
    syntax: r#"to_float16_or_zero(x)"#,
    arguments: r#"- `x` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 16-bit IEEE 754 floating point value if successful, otherwise `0`. [`Float16`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_float16_or_zero('1.5'),
    to_float16_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_float16_or_zero('1.5'): 1.5
to_float16_or_zero('abc'): 0
```
"#,
    introduced_in: r#"0.1.12"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT32_01C50B94: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Float32](/reference/data-types/float).
Throws an exception in case of an error.

Supported arguments:
- Values of type (U)Int*.
- String representations of (U)Int8/16/32/128/256.
- Values of type Float*, including `NaN` and `Inf`.
- String representations of Float*, including `NaN` and `Inf` (case-insensitive).

Unsupported arguments:
- String representations of binary and hexadecimal values, e.g. `SELECT to_float32('0xc0fe');`.

See also:
- [`to_float32_or_zero`](#to_float32_or_zero).
- [`to_float32_or_null`](#to_float32_or_null).
- [`to_float32_or_default`](#to_float32_or_default).
"#,
    syntax: r#"to_float32(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 32-bit floating point value. [`Float32`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_float32(42.7),
    to_float32('42.7'),
    to_float32('NaN')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_float32(42.7):   42.7
to_float32('42.7'): 42.7
to_float32('NaN'):  nan
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT32ORDEFAULT_0588634D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_float32`](#to_float32), this function converts an input value to a value of type [Float32](/reference/data-types/float) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_float32_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`Float32`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Float32 if successful, otherwise returns the default value if passed or 0 if not. [`Float32`](/reference/data-types/float)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_float32_or_default('8', CAST('0', 'Float32'))
```

```response title=Response
8
```

**Failed conversion**

```sql title=Query
SELECT to_float32_or_default('abc', CAST('0', 'Float32'))
```

```response title=Response
0
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT32ORNULL_9E548842: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Float32](/reference/data-types/float) but returns `NULL` in case of an error.
Like [`to_float32`](#to_float32) but returns `NULL` instead of throwing an exception on conversion errors.

Supported arguments:
- Values of type (U)Int*.
- String representations of (U)Int8/16/32/128/256.
- Values of type Float*, including `NaN` and `Inf`.
- String representations of Float*, including `NaN` and `Inf` (case-insensitive).

Unsupported arguments (return `NULL`):
- String representations of binary and hexadecimal values, e.g. `SELECT to_float32_or_null('0xc0fe');`.
- Invalid string formats.

See also:
- [`to_float32`](#to_float32).
- [`to_float32_or_zero`](#to_float32_or_zero).
- [`to_float32_or_default`](#to_float32_or_default).
"#,
    syntax: r#"to_float32_or_null(x)"#,
    arguments: r#"- `x` — A string representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 32-bit Float value if successful, otherwise `NULL`. [`Float32`](/reference/data-types/float) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_float32_or_null('42.7'),
    to_float32_or_null('NaN'),
    to_float32_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_float32_or_null('42.7'): 42.7
to_float32_or_null('NaN'):  nan
to_float32_or_null('abc'):  \N
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT32ORZERO_6AE325E6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Float32](/reference/data-types/float) but returns `0` in case of an error.
Like [`to_float32`](#to_float32) but returns `0` instead of throwing an exception on conversion errors.

See also:
- [`to_float32`](#to_float32).
- [`to_float32_or_null`](#to_float32_or_null).
- [`to_float32_or_default`](#to_float32_or_default).
"#,
    syntax: r#"to_float32_or_zero(x)"#,
    arguments: r#"- `x` — A string representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 32-bit Float value if successful, otherwise `0`. [`Float32`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_float32_or_zero('42.7'),
    to_float32_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_float32_or_zero('42.7'): 42.7
to_float32_or_zero('abc'):  0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT64_8F8144AF: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Float64`](/reference/data-types/float).
Throws an exception in case of an error.

Supported arguments:
- Values of type (U)Int*.
- String representations of (U)Int8/16/32/128/256.
- Values of type Float*, including `NaN` and `Inf`.
- String representations of type Float*, including `NaN` and `Inf` (case-insensitive).

Unsupported arguments:
- String representations of binary and hexadecimal values, e.g. `SELECT to_float64('0xc0fe');`.

See also:
- [`to_float64_or_zero`](#to_float64_or_zero).
- [`to_float64_or_null`](#to_float64_or_null).
- [`to_float64_or_default`](#to_float64_or_default).
"#,
    syntax: r#"to_float64(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 64-bit floating point value. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_float64(42.7),
    to_float64('42.7'),
    to_float64('NaN')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_float64(42.7):   42.7
to_float64('42.7'): 42.7
to_float64('NaN'):  nan
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT64ORDEFAULT_07A246CC: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_float64`](#to_float64), this function converts an input value to a value of type [Float64](/reference/data-types/float) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_float64_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`Float64`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Float64 if successful, otherwise returns the default value if passed or 0 if not. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_float64_or_default('8', CAST('0', 'Float64'))
```

```response title=Response
8
```

**Failed conversion**

```sql title=Query
SELECT to_float64_or_default('abc', CAST('0', 'Float64'))
```

```response title=Response
0
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT64ORNULL_ED401AC2: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Float64](/reference/data-types/float) but returns `NULL` in case of an error.
Like [`to_float64`](#to_float64) but returns `NULL` instead of throwing an exception on conversion errors.

Supported arguments:
- Values of type (U)Int*.
- String representations of (U)Int8/16/32/128/256.
- Values of type Float*, including `NaN` and `Inf`.
- String representations of type Float*, including `NaN` and `Inf` (case-insensitive).

Unsupported arguments (return `NULL`):
- String representations of binary and hexadecimal values, e.g. `SELECT to_float64_or_null('0xc0fe');`.
- Invalid string formats.

See also:
- [`to_float64`](#to_float64).
- [`to_float64_or_zero`](#to_float64_or_zero).
- [`to_float64_or_default`](#to_float64_or_default).
"#,
    syntax: r#"to_float64_or_null(x)"#,
    arguments: r#"- `x` — A string representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 64-bit Float value if successful, otherwise `NULL`. [`Float64`](/reference/data-types/float) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_float64_or_null('42.7'),
    to_float64_or_null('NaN'),
    to_float64_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_float64_or_null('42.7'): 42.7
to_float64_or_null('NaN'):  nan
to_float64_or_null('abc'):  \N
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOFLOAT64ORZERO_B3481B49: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Float64](/reference/data-types/float) but returns `0` in case of an error.
Like [`to_float64`](#to_float64) but returns `0` instead of throwing an exception on conversion errors.

See also:
- [`to_float64`](#to_float64).
- [`to_float64_or_null`](#to_float64_or_null).
- [`to_float64_or_default`](#to_float64_or_default).
"#,
    syntax: r#"to_float64_or_zero(x)"#,
    arguments: r#"- `x` — A string representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 64-bit Float value if successful, otherwise `0`. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_float64_or_zero('42.7'),
    to_float64_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_float64_or_zero('42.7'): 42.7
to_float64_or_zero('abc'):  0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOHOUR_E3BA4D7D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the hour component (0-23) of a `DateTime` or `DateTime64` value.
"#,
    syntax: r#"hour(datetime)"#,
    arguments: r#"- `datetime` — Date with time to get the hour from. [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the hour (0-23) of `datetime`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT hour(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─hour(to_datetime('2023-04-21 10:20:30'))─┐
│                                        10 │
└───────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT128_11AB0615: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Int128](/reference/data-types/int-uint).
Throws an exception in case of an error.
The function uses rounding towards zero, meaning it truncates fractional digits of numbers.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported arguments:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int128('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of Int128, the result over or under flows.
This is not considered an error.
:::

See also:
- [`to_int128_or_zero`](#to_int128_or_zero).
- [`to_int128_or_null`](#to_int128_or_null).
- [`to_int128_or_default`](#to_int128_or_default).
"#,
    syntax: r#"to_int128(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 128-bit integer value. [`Int128`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int128(-128),
    to_int128(-128.8),
    to_int128('-128')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int128(-128):   -128
to_int128(-128.8): -128
to_int128('-128'): -128
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT128ORDEFAULT_EA2DC580: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int128`](#to_int128), this function converts an input value to a value of type [Int128](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_int128_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`Int128`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int128 if successful, otherwise returns the default value if passed, or 0 if not. [`Int128`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_int128_or_default('-128', CAST('-1', 'Int128'))
```

```response title=Response
-128
```

**Failed conversion**

```sql title=Query
SELECT to_int128_or_default('abc', CAST('-1', 'Int128'))
```

```response title=Response
-1
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT128ORNULL_EBC48BAD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int128`](#to_int128), this function converts an input value to a value of type [Int128](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `NULL`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int128_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int128](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_int128`](#to_int128).
- [`to_int128_or_zero`](#to_int128_or_zero).
- [`to_int128_or_default`](#to_int128_or_default).
"#,
    syntax: r#"to_int128_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int128, otherwise `NULL` if the conversion is unsuccessful. [`Int128`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int128_or_null('-128'),
    to_int128_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int128_or_null('-128'): -128
to_int128_or_null('abc'):  \N
```
"#,
    introduced_in: r#"20.8.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT128ORZERO_833AE3F9: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to type [Int128](/reference/data-types/int-uint) but returns `0` in case of an error.
Like [`to_int128`](#to_int128) but returns `0` instead of throwing an exception.

See also:
- [`to_int128`](#to_int128).
- [`to_int128_or_null`](#to_int128_or_null).
- [`to_int128_or_default`](#to_int128_or_default).
"#,
    syntax: r#"to_int128_or_zero(x)"#,
    arguments: r#"- `x` — Input value to convert. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal) or [`(U)Int*`](/reference/data-types/int-uint) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    parameters: r#""#,
    returned_value: r#"Returns the converted input value, otherwise `0` if conversion fails. [`Int128`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_int128_or_zero('123')
```

```response title=Response
123
```

**Failed conversion returns zero**

```sql title=Query
SELECT to_int128_or_zero('abc')
```

```response title=Response
0
```
"#,
    introduced_in: r#"20.8.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT16_FDCCDD6D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Int16`](/reference/data-types/int-uint).
Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported arguments:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int16('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int16](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
For example: `SELECT to_int16(32768) == -32768;`.
:::

:::note
The function uses [rounding towards zero](https://en.wikipedia.org/wiki/Rounding#Rounding_towards_zero), meaning it truncates fractional digits of numbers.
:::

See also:
- [`to_int16_or_zero`](#to_int16_or_zero).
- [`to_int16_or_null`](#to_int16_or_null).
- [`to_int16_or_default`](#to_int16_or_default).
"#,
    syntax: r#"to_int16(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 16-bit integer value. [`Int16`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int16(-16),
    to_int16(-16.16),
    to_int16('-16')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int16(-16):    -16
to_int16(-16.16): -16
to_int16('-16'):  -16
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT16ORDEFAULT_0D4E7AC3: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int16`](#to_int16), this function converts an input value to a value of type [Int16](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_int16_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`Int16`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int16 if successful, otherwise returns the default value if passed, or 0 if not. [`Int16`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_int16_or_default('-16', CAST('-1', 'Int16'))
```

```response title=Response
-16
```

**Failed conversion**

```sql title=Query
SELECT to_int16_or_default('abc', CAST('-1', 'Int16'))
```

```response title=Response
-1
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT16ORNULL_20BF0FC5: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int16`](#to_int16), this function converts an input value to a value of type [Int16](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `NULL`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int16_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int16](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_int16`](#to_int16).
- [`to_int16_or_zero`](#to_int16_or_zero).
- [`to_int16_or_default`](#to_int16_or_default).
"#,
    syntax: r#"to_int16_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type `Int16`, otherwise `NULL` if the conversion is unsuccessful. [`Int16`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int16_or_null('-16'),
    to_int16_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int16_or_null('-16'): -16
to_int16_or_null('abc'): \N
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT16ORZERO_A41C1410: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int16`](#to_int16), this function converts an input value to a value of type [Int16](/reference/data-types/int-uint) but returns `0` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `0`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int16_or_zero('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int16](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_int16`](#to_int16).
- [`to_int16_or_null`](#to_int16_or_null).
- [`to_int16_or_default`](#to_int16_or_default).
"#,
    syntax: r#"to_int16_or_zero(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int16, otherwise `0` if the conversion is unsuccessful. [`Int16`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int16_or_zero('16'),
    to_int16_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int16_or_zero('16'): 16
to_int16_or_zero('abc'): 0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT256_E5B806D8: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [Int256](/reference/data-types/int-uint).
Throws an exception in case of an error.
The function uses rounding towards zero, meaning it truncates fractional digits of numbers.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported arguments:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int256('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of Int256, the result over or under flows.
This is not considered an error.
:::

See also:
- [`to_int256_or_zero`](#to_int256_or_zero).
- [`to_int256_or_null`](#to_int256_or_null).
- [`to_int256_or_default`](#to_int256_or_default).
"#,
    syntax: r#"to_int256(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 256-bit integer value. [`Int256`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int256(-256),
    to_int256(-256.256),
    to_int256('-256')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int256(-256):     -256
to_int256(-256.256): -256
to_int256('-256'):   -256
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT256ORDEFAULT_8A744662: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int256`](#to_int256), this function converts an input value to a value of type [Int256](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_int256_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`Int256`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int256 if successful, otherwise returns the default value if passed, or 0 if not. [`Int256`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_int256_or_default('-256', CAST('-1', 'Int256'))
```

```response title=Response
-256
```

**Failed conversion**

```sql title=Query
SELECT to_int256_or_default('abc', CAST('-1', 'Int256'))
```

```response title=Response
-1
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT256ORNULL_3A9AA453: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int256`](#to_int256), this function converts an input value to a value of type [Int256](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `NULL`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int256_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int256](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_int256`](#to_int256).
- [`to_int256_or_zero`](#to_int256_or_zero).
- [`to_int256_or_default`](#to_int256_or_default).
"#,
    syntax: r#"to_int256_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int256, otherwise `NULL` if the conversion is unsuccessful. [`Int256`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int256_or_null('-256'),
    to_int256_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int256_or_null('-256'): -256
to_int256_or_null('abc'):  \N
```
"#,
    introduced_in: r#"20.8.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT256ORZERO_95CF83EF: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to type [Int256](/reference/data-types/int-uint) but returns `0` in case of an error.
Like [`to_int256`](#to_int256) but returns `0` instead of throwing an exception.

See also:
- [`to_int256`](#to_int256).
- [`to_int256_or_null`](#to_int256_or_null).
- [`to_int256_or_default`](#to_int256_or_default).
"#,
    syntax: r#"to_int256_or_zero(x)"#,
    arguments: r#"- `x` — Input value to convert. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal) or [`(U)Int*`](/reference/data-types/int-uint) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    parameters: r#""#,
    returned_value: r#"Returns the converted input value, otherwise `0` if conversion fails. [`Int256`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_int256_or_zero('123')
```

```response title=Response
123
```

**Failed conversion returns zero**

```sql title=Query
SELECT to_int256_or_zero('abc')
```

```response title=Response
0
```
"#,
    introduced_in: r#"20.8.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT32_E6F7B9AD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Int32`](/reference/data-types/int-uint).
Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported arguments:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int32('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int32](/reference/data-types/int-uint), the result over or under flows.
This is not considered an error.
For example: `SELECT to_int32(2147483648) == -2147483648;`
:::

:::note
The function uses [rounding towards zero](https://en.wikipedia.org/wiki/Rounding#Rounding_towards_zero), meaning it truncates fractional digits of numbers.
:::

See also:
- [`to_int32_or_zero`](#to_int32_or_zero).
- [`to_int32_or_null`](#to_int32_or_null).
- [`to_int32_or_default`](#to_int32_or_default).
"#,
    syntax: r#"to_int32(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 32-bit integer value. [`Int32`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int32(-32),
    to_int32(-32.32),
    to_int32('-32')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int32(-32):    -32
to_int32(-32.32): -32
to_int32('-32'):  -32
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT32ORDEFAULT_E9A4B286: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int32`](#to_int32), this function converts an input value to a value of type [Int32](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_int32_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`Int32`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int32 if successful, otherwise returns the default value if passed or 0 if not. [`Int32`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_int32_or_default('-32', CAST('-1', 'Int32'))
```

```response title=Response
-32
```

**Failed conversion**

```sql title=Query
SELECT to_int32_or_default('abc', CAST('-1', 'Int32'))
```

```response title=Response
-1
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT32ORNULL_718BA860: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int32`](#to_int32), this function converts an input value to a value of type [Int32](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `NULL`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int32_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int32](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_int32`](#to_int32).
- [`to_int32_or_zero`](#to_int32_or_zero).
- [`to_int32_or_default`](#to_int32_or_default).
"#,
    syntax: r#"to_int32_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int32, otherwise `NULL` if the conversion is unsuccessful. [`Int32`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int32_or_null('-32'),
    to_int32_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int32_or_null('-32'): -32
to_int32_or_null('abc'): \N
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT32ORZERO_EEAE0B86: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int32`](#to_int32), this function converts an input value to a value of type [Int32](/reference/data-types/int-uint) but returns `0` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `0`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int32_or_zero('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int32](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_int32`](#to_int32).
- [`to_int32_or_null`](#to_int32_or_null).
- [`to_int32_or_default`](#to_int32_or_default).
"#,
    syntax: r#"to_int32_or_zero(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int32, otherwise `0` if the conversion is unsuccessful. [`Int32`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int32_or_zero('32'),
    to_int32_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int32_or_zero('32'): 32
to_int32_or_zero('abc'): 0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT64_D8136A77: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Int64`](/reference/data-types/int-uint).
Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported arguments:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int64('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int64](/reference/data-types/int-uint), the result over or under flows.
This is not considered an error.
For example: `SELECT to_int64(9223372036854775808) == -9223372036854775808;`
:::

:::note
The function uses [rounding towards zero](https://en.wikipedia.org/wiki/Rounding#Rounding_towards_zero), meaning it truncates fractional digits of numbers.
:::

See also:
- [`to_int64_or_zero`](#to_int64_or_zero).
- [`to_int64_or_null`](#to_int64_or_null).
- [`to_int64_or_default`](#to_int64_or_default).
"#,
    syntax: r#"to_int64(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. Supported: values or string representations of type (U)Int*, values of type Float*. Unsupported: string representations of Float* values including NaN and Inf, string representations of binary and hexadecimal values. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 64-bit integer value. [`Int64`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int64(-64),
    to_int64(-64.64),
    to_int64('-64')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int64(-64):    -64
to_int64(-64.64): -64
to_int64('-64'):  -64
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT64ORDEFAULT_391CC9A3: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int64`](#to_int64), this function converts an input value to a value of type [Int64](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_int64_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`Int64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int64 if successful, otherwise returns the default value if passed, or 0 if not. [`Int64`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_int64_or_default('-64', CAST('-1', 'Int64'))
```

```response title=Response
-64
```

**Failed conversion**

```sql title=Query
SELECT to_int64_or_default('abc', CAST('-1', 'Int64'))
```

```response title=Response
-1
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT64ORNULL_E7BC6E40: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int64`](#to_int64), this function converts an input value to a value of type [Int64](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `NULL`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int64_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int64](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_int64`](#to_int64).
- [`to_int64_or_zero`](#to_int64_or_zero).
- [`to_int64_or_default`](#to_int64_or_default).
"#,
    syntax: r#"to_int64_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int64, otherwise `NULL` if the conversion is unsuccessful. [`Int64`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int64_or_null('-64'),
    to_int64_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int64_or_null('-64'): -64
to_int64_or_null('abc'): \N
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT64ORZERO_4BFD914F: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to type [Int64](/reference/data-types/int-uint) but returns `0` in case of an error.
Like [`to_int64`](#to_int64) but returns `0` instead of throwing an exception.

See also:
- [`to_int64`](#to_int64).
- [`to_int64_or_null`](#to_int64_or_null).
- [`to_int64_or_default`](#to_int64_or_default).
"#,
    syntax: r#"to_int64_or_zero(x)"#,
    arguments: r#"- `x` — Input value to convert. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal) or [`(U)Int*`](/reference/data-types/int-uint) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    parameters: r#""#,
    returned_value: r#"Returns the converted input value, otherwise `0` if conversion fails. [`Int64`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_int64_or_zero('123')
```

```response title=Response
123
```

**Failed conversion returns zero**

```sql title=Query
SELECT to_int64_or_zero('abc')
```

```response title=Response
0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT8_BF51390B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`Int8`](/reference/data-types/int-uint).
Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported arguments:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int8('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int8](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
For example: `SELECT to_int8(128) == -128;`.
:::

:::note
The function uses [rounding towards zero](https://en.wikipedia.org/wiki/Rounding#Rounding_towards_zero), meaning it truncates fractional digits of numbers.
:::

See also:
- [`to_int8_or_zero`](#to_int8_or_zero).
- [`to_int8_or_null`](#to_int8_or_null).
- [`to_int8_or_default`](#to_int8_or_default).
"#,
    syntax: r#"to_int8(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns an 8-bit integer value. [`Int8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int8(-8),
    to_int8(-8.8),
    to_int8('-8')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int8(-8):   -8
to_int8(-8.8): -8
to_int8('-8'): -8
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT8ORDEFAULT_497A1B99: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int8`](#to_int8), this function converts an input value to a value of type [Int8](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_int8_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`Int8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int8 if successful, otherwise returns the default value if passed, or 0 if not. [`Int8`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_int8_or_default('-8', CAST('-1', 'Int8'))
```

```response title=Response
-8
```

**Failed conversion**

```sql title=Query
SELECT to_int8_or_default('abc', CAST('-1', 'Int8'))
```

```response title=Response
-1
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT8ORNULL_A222B57A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int8`](#to_int8), this function converts an input value to a value of type [Int8](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `NULL`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int8_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int8](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_int8`](#to_int8).
- [`to_int8_or_zero`](#to_int8_or_zero).
- [`to_int8_or_default`](#to_int8_or_default).
"#,
    syntax: r#"to_int8_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int8, otherwise `NULL` if the conversion is unsuccessful. [`Int8`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int8_or_null('-8'),
    to_int8_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int8_or_null('-8'):  -8
to_int8_or_null('abc'): \N
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINT8ORZERO_0AC567ED: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_int8`](#to_int8), this function converts an input value to a value of type [Int8](/reference/data-types/int-uint) but returns `0` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `0`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_int8_or_zero('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [Int8](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_int8`](#to_int8).
- [`to_int8_or_null`](#to_int8_or_null).
- [`to_int8_or_default`](#to_int8_or_default).
"#,
    syntax: r#"to_int8_or_zero(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type Int8, otherwise `0` if the conversion is unsuccessful. [`Int8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_int8_or_zero('8'),
    to_int8_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_int8_or_zero('8'): 8
to_int8_or_zero('abc'): 0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVAL_DEF41CD3: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Creates an Interval value from a numeric value and a unit string.

This function provides a unified way to create intervals of different types (seconds, minutes, hours, days, weeks, months, quarters, years)
from a single function by specifying the unit as a string argument. The unit string is case-insensitive.

This is equivalent to calling type-specific functions like `to_interval_second`, `to_interval_minute`, `to_interval_day`, etc.,
but allows the unit to be specified dynamically as a string parameter.
"#,
    syntax: r#"to_interval(value, unit)"#,
    arguments: r#"- `value` — The numeric value representing the number of units. Can be any numeric type. [`Int8`](/reference/data-types/int-uint) or [`Int16`](/reference/data-types/int-uint) or [`Int32`](/reference/data-types/int-uint) or [`Int64`](/reference/data-types/int-uint) or [`UInt8`](/reference/data-types/int-uint) or [`UInt16`](/reference/data-types/int-uint) or [`UInt32`](/reference/data-types/int-uint) or [`UInt64`](/reference/data-types/int-uint) or [`Float32`](/reference/data-types/float) or [`Float64`](/reference/data-types/float)
- `unit` — The unit of time. Must be a constant string. Valid values: 'nanosecond', 'microsecond', 'millisecond', 'second', 'minute', 'hour', 'day', 'week', 'month', 'quarter', 'year'. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an Interval value of the specified type. The result type depends on the unit: IntervalNanosecond, IntervalMicrosecond, IntervalMillisecond, IntervalSecond, IntervalMinute, IntervalHour, IntervalDay, IntervalWeek, IntervalMonth, IntervalQuarter, or IntervalYear. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Create intervals with different units**

```sql title=Query
SELECT
    to_interval(5, 'second') AS seconds,
    to_interval(3, 'day') AS days,
    to_interval(2, 'month') AS months
```

```response title=Response
┌─seconds─┬─days─┬─months─┐
│ 5       │ 3    │ 2      │
└─────────┴──────┴────────┘
```

**Use intervals in date arithmetic**

```sql title=Query
SELECT
    now() AS current_time,
    now() + to_interval(1, 'hour') AS one_hour_later,
    now() - to_interval(7, 'day') AS week_ago
```

```response title=Response
┌─────────current_time─┬──one_hour_later─────┬────────────week_ago─┐
│ 2025-01-04 10:30:00  │ 2025-01-04 11:30:00 │ 2024-12-28 10:30:00 │
└──────────────────────┴─────────────────────┴─────────────────────┘
```

**Dynamic interval creation**

```sql title=Query
SELECT to_date('2025-01-01') + to_interval(number, 'day') AS dates
FROM numbers(5)
```

```response title=Response
┌──────dates─┐
│ 2025-01-01 │
│ 2025-01-02 │
│ 2025-01-03 │
│ 2025-01-04 │
│ 2025-01-05 │
└────────────┘
```
"#,
    introduced_in: r#"25.4.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVALDAY_43920214: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an interval of `n` days of data type [`IntervalDay`](/reference/data-types/special-data-types/interval).
"#,
    syntax: r#"to_interval_day(n)"#,
    arguments: r#"- `n` — Number of days. Integer numbers or string representations thereof, and float numbers. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an interval of `n` days. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH
    to_date('2025-06-15') AS date,
    to_interval_day(5) AS interval_to_days
SELECT date + interval_to_days AS result
```

```response title=Response
┌─────result─┐
│ 2025-06-20 │
└────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVALHOUR_8153D0B6: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an interval of `n` hours of data type [`IntervalHour`](/reference/data-types/special-data-types/interval).
"#,
    syntax: r#"to_interval_hour(n)"#,
    arguments: r#"- `n` — Number of hours. Integer numbers or string representations thereof, and float numbers. [`Int*`](/reference/data-types/int-uint) or [`UInt*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an interval of `n` hours. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH
    to_date('2025-06-15') AS date,
    to_interval_hour(12) AS interval_to_hours
SELECT date + interval_to_hours AS result
```

```response title=Response
┌──────────────result─┐
│ 2025-06-15 12:00:00 │
└─────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVALMICROSECOND_98E0E8BD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an interval of `n` microseconds of data type [`IntervalMicrosecond`](/reference/data-types/special-data-types/interval).
"#,
    syntax: r#"to_interval_microsecond(n)"#,
    arguments: r#"- `n` — Number of microseconds. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an interval of `n` microseconds. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH
    to_datetime('2025-06-15') AS date,
    to_interval_microsecond(30) AS interval_to_microseconds
SELECT date + interval_to_microseconds AS result
```

```response title=Response
┌─────────────────────result─┐
│ 2025-06-15 00:00:00.000030 │
└────────────────────────────┘
```
"#,
    introduced_in: r#"22.6.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVALMILLISECOND_63BAD08A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an interval of `n` milliseconds of data type [IntervalMillisecond](/reference/data-types/special-data-types/interval).
"#,
    syntax: r#"to_interval_millisecond(n)"#,
    arguments: r#"- `n` — Number of milliseconds. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an interval of `n` milliseconds. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH
    to_datetime('2025-06-15') AS date,
    to_interval_millisecond(30) AS interval_to_milliseconds
SELECT date + interval_to_milliseconds AS result
```

```response title=Response
┌──────────────────result─┐
│ 2025-06-15 00:00:00.030 │
└─────────────────────────┘
```
"#,
    introduced_in: r#"22.6.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVALMINUTE_75681B35: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an interval of `n` minutes of data type [`IntervalMinute`](/reference/data-types/special-data-types/interval).
"#,
    syntax: r#"to_interval_minute(n)"#,
    arguments: r#"- `n` — Number of minutes. Integer numbers or string representations thereof, and float numbers. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an interval of `n` minutes. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH
    to_date('2025-06-15') AS date,
    to_interval_minute(12) AS interval_to_minutes
SELECT date + interval_to_minutes AS result
```

```response title=Response
┌──────────────result─┐
│ 2025-06-15 00:12:00 │
└─────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVALMONTH_3F42AC89: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an interval of `n` months of data type [`IntervalMonth`](/reference/data-types/special-data-types/interval).
"#,
    syntax: r#"to_interval_month(n)"#,
    arguments: r#"- `n` — Number of months. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an interval of `n` months. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH
    to_date('2025-06-15') AS date,
    to_interval_month(1) AS interval_to_month
SELECT date + interval_to_month AS result
```

```response title=Response
┌─────result─┐
│ 2025-07-15 │
└────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVALNANOSECOND_BBD1D4F1: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an interval of `n` nanoseconds of data type [`IntervalNanosecond`](/reference/data-types/special-data-types/interval).
"#,
    syntax: r#"to_interval_nanosecond(n)"#,
    arguments: r#"- `n` — Number of nanoseconds. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an interval of `n` nanoseconds. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH
    to_datetime('2025-06-15') AS date,
    to_interval_nanosecond(30) AS interval_to_nanoseconds
SELECT date + interval_to_nanoseconds AS result
```

```response title=Response
┌────────────────────────result─┐
│ 2025-06-15 00:00:00.000000030 │
└───────────────────────────────┘
```
"#,
    introduced_in: r#"22.6.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVALQUARTER_C0B12944: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an interval of `n` quarters of data type [`IntervalQuarter`](/reference/data-types/special-data-types/interval).
"#,
    syntax: r#"to_interval_quarter(n)"#,
    arguments: r#"- `n` — Number of quarters. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an interval of `n` quarters. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH
    to_date('2025-06-15') AS date,
    to_interval_quarter(1) AS interval_to_quarter
SELECT date + interval_to_quarter AS result
```

```response title=Response
┌─────result─┐
│ 2025-09-15 │
└────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVALSECOND_F446164A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an interval of `n` seconds of data type [`IntervalSecond`](/reference/data-types/special-data-types/interval).
"#,
    syntax: r#"to_interval_second(n)"#,
    arguments: r#"- `n` — Number of seconds. Integer numbers or string representations thereof, and float numbers. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an interval of `n` seconds. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH
    to_date('2025-06-15') AS date,
    to_interval_second(30) AS interval_to_seconds
SELECT date + interval_to_seconds AS result
```

```response title=Response
┌──────────────result─┐
│ 2025-06-15 00:00:30 │
└─────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVALWEEK_14B15C3A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an interval of `n` weeks of data type [`IntervalWeek`](/reference/data-types/special-data-types/interval).
"#,
    syntax: r#"to_interval_week(n)"#,
    arguments: r#"- `n` — Number of weeks. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an interval of `n` weeks. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH
    to_date('2025-06-15') AS date,
    to_interval_week(1) AS interval_to_week
SELECT date + interval_to_week AS result
```

```response title=Response
┌─────result─┐
│ 2025-06-22 │
└────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOINTERVALYEAR_64A7A1BE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an interval of `n` years of data type [`IntervalYear`](/reference/data-types/special-data-types/interval).
"#,
    syntax: r#"to_interval_year(n)"#,
    arguments: r#"- `n` — Number of years. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an interval of `n` years. [`Interval`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH
    to_date('2024-06-15') AS date,
    to_interval_year(1) AS interval_to_year
SELECT date + interval_to_year AS result
```

```response title=Response
┌─────result─┐
│ 2025-06-15 │
└────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOIPV4_F097DFAD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a string or a UInt32 form of IPv4 address to type IPv4.
It is similar to [`IPv4StringToNum`](/reference/functions/regular-functions/ip-address-functions#IPv4StringToNum) and [`IPv4NumToString`](/reference/functions/regular-functions/ip-address-functions#IPv4NumToString) functions but it supports both string and unsigned integer data types as input arguments."#,
    syntax: r#"to_ipv4(x)"#,
    arguments: r#"- `x` — An IPv4 address [`String`](/reference/data-types/string) or [`UInt8/16/32`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns an IPv4 address. [`IPv4`](/reference/data-types/ipv4)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_ipv4('171.225.130.45');
```

```response title=Response
┌─to_ipv4('171.225.130.45')─┐
│ 171.225.130.45           │
└──────────────────────────┘
```

**Comparison with IPv4StringToNum and IPv4NumToString functions.**

```sql title=Query
WITH
    '171.225.130.45' AS IPv4_string
SELECT
    hex_encode(IPv4StringToNum(IPv4_string)),
    hex_encode(to_ipv4(IPv4_string))
```

```response title=Response
┌─hex_encode(IPv4StringToNum(IPv4_string))─┬─hex_encode(to_ipv4(IPv4_string))─┐
│ ABE1822D                          │ ABE1822D                 │
└───────────────────────────────────┴──────────────────────────┘
```

**Conversion from an integer**

```sql title=Query
SELECT to_ipv4(2130706433);
```

```response title=Response
┌─to_ipv4(2130706433)─┐
│ 127.0.0.1          │
└────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"IP Address"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOIPV4ORDEFAULT_4BDE19A9: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a string or a UInt32 form of an IPv4 address to [`IPv4`](/reference/data-types/ipv4) type.
If the IPv4 address has an invalid format, it returns `0.0.0.0` (0 IPv4), or the provided IPv4 default.
"#,
    syntax: r#"to_ipv4_or_default(string[, default])"#,
    arguments: r#"- `string` — IP address string to convert. [`String`](/reference/data-types/string)
- `default` — Optional. The value to return if string is an invalid IPv4 address. [`IPv4`](/reference/data-types/ipv4)"#,
    parameters: r#""#,
    returned_value: r#"Returns a string converted to the current IPv4 address, or the default value if conversion fails. [`IPv4`](/reference/data-types/ipv4)"#,
    examples: r#"**Valid and invalid IPv4 strings**

```sql title=Query
WITH
    '192.168.1.1' AS valid_IPv4_string,
    '999.999.999.999' AS invalid_IPv4_string,
    'not_an_ip' AS malformed_string
SELECT
    to_ipv4_or_default(valid_IPv4_string) AS valid,
    to_ipv4_or_default(invalid_IPv4_string) AS default_value,
    to_ipv4_or_default(malformed_string, to_ipv4('8.8.8.8')) AS provided_default;
```

```response title=Response
┌─valid─────────┬─default_value─┬─provided_default─┐
│ 192.168.1.1   │ 0.0.0.0       │ 8.8.8.8          │
└───────────────┴───────────────┴──────────────────┘
```
"#,
    introduced_in: r#"22.3.0"#,
    categories: r#"IP Address"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOIPV4ORNULL_74C36953: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type `IPv4` but returns `NULL` in case of an error.
Like [`to_ipv4`](#to_ipv4) but returns `NULL` instead of throwing an exception on conversion errors.

Supported arguments:
- String representations of IPv4 addresses in dotted decimal notation.
- Integer representations of IPv4 addresses.

Unsupported arguments (return `NULL`):
- Invalid IP address formats.
- IPv6 addresses.
- Out-of-range values.
- Malformed addresses.
"#,
    syntax: r#"to_ipv4_or_null(x)"#,
    arguments: r#"- `x` — A string or integer representation of an IPv4 address. [`String`](/reference/data-types/string) or [`Integer`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns an IPv4 address if successful, otherwise `NULL`. [`IPv4`](/reference/data-types/ipv4) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_ipv4_or_null('192.168.1.1') AS valid_ip,
    to_ipv4_or_null('invalid.ip') AS invalid_ip
```

```response title=Response
┌─valid_ip────┬─invalid_ip─┐
│ 192.168.1.1 │       ᴺᵁᴸᴸ │
└─────────────┴────────────┘
```
"#,
    introduced_in: r#"22.3.0"#,
    categories: r#"IP Address"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOIPV4ORZERO_468187FE: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [IPv4](/reference/data-types/ipv4) but returns zero IPv4 address in case of an error.
Like [`to_ipv4`](#to_ipv4) but returns zero IPv4 address (`0.0.0.0`) instead of throwing an exception on conversion errors.

Supported arguments:
- String representations of IPv4 addresses in dotted decimal notation.
- Integer representations of IPv4 addresses.

Unsupported arguments (return zero IPv4):
- Invalid IP address formats.
- IPv6 addresses.
- Out-of-range values.
"#,
    syntax: r#"to_ipv4_or_zero(x)"#,
    arguments: r#"- `x` — A string or integer representation of an IPv4 address. [`String`](/reference/data-types/string) or [`Integer`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns an IPv4 address if successful, otherwise zero IPv4 address (`0.0.0.0`). [`IPv4`](/reference/data-types/ipv4)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_ipv4_or_zero('192.168.1.1') AS valid_ip,
    to_ipv4_or_zero('invalid.ip') AS invalid_ip
```

```response title=Response
┌─valid_ip────┬─invalid_ip─┐
│ 192.168.1.1 │ 0.0.0.0    │
└─────────────┴────────────┘
```
"#,
    introduced_in: r#"23.1.0"#,
    categories: r#"IP Address"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOIPV6_F6B6116C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
onverts a string or a `UInt128` form of IPv6 address to [`IPv6`](/reference/data-types/ipv6) type.
For strings, if the IPv6 address has an invalid format, returns an empty value.
Similar to [`IPv6StringToNum`](/reference/functions/regular-functions/ip-address-functions#IPv6StringToNum) and [`IPv6NumToString`](/reference/functions/regular-functions/ip-address-functions#IPv6NumToString) functions, which convert IPv6 address to and from binary format (i.e. `FixedString(16)`).

If the input string contains a valid IPv4 address, then the IPv6 equivalent of the IPv4 address is returned."#,
    syntax: r#"to_ipv6(x)"#,
    arguments: r#"- `x` — An IP address. [`String`](/reference/data-types/string) or [`UInt128`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns an IPv6 address. [`IPv6`](/reference/data-types/ipv6)"#,
    examples: r#"**Usage example**

```sql title=Query
WITH '2001:438:ffff::407d:1bc1' AS IPv6_string
SELECT
    hex_encode(IPv6StringToNum(IPv6_string)),
    hex_encode(to_ipv6(IPv6_string));
```

```response title=Response
┌─hex_encode(IPv6StringToNum(IPv6_string))─┬─hex_encode(to_ipv6(IPv6_string))─────────┐
│ 20010438FFFF000000000000407D1BC1  │ 20010438FFFF000000000000407D1BC1 │
└───────────────────────────────────┴──────────────────────────────────┘
```

**IPv4-to-IPv6 mapping**

```sql title=Query
SELECT to_ipv6('127.0.0.1');
```

```response title=Response
┌─to_ipv6('127.0.0.1')─┐
│ ::ffff:127.0.0.1    │
└─────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"IP Address"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOIPV6ORDEFAULT_1FD60A5D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a string or a UInt128 form of IPv6 address to [`IPv6`](/reference/data-types/ipv6) type.
If the IPv6 address has an invalid format, it returns `::` (0 IPv6) or the provided IPv6 default.
"#,
    syntax: r#"to_ipv6_or_default(string[, default])"#,
    arguments: r#"- `string` — IP address string to convert. - `default` — Optional. The value to return if string has an invalid format."#,
    parameters: r#""#,
    returned_value: r#"Returns the IPv6 address, otherwise `::` or the provided optional default if argument `string` has an invalid format. [`IPv6`](/reference/data-types/ipv6)"#,
    examples: r#"**Valid and invalid IPv6 strings**

```sql title=Query
WITH
    '2001:0db8:85a3:0000:0000:8a2e:0370:7334' AS valid_IPv6_string,
    '2001:0db8:85a3::8a2e:370g:7334' AS invalid_IPv6_string,
    'not_an_ipv6' AS malformed_string
SELECT
    to_ipv6_or_default(valid_IPv6_string) AS valid,
    to_ipv6_or_default(invalid_IPv6_string) AS default_value,
    to_ipv6_or_default(malformed_string, to_ipv6('::1')) AS provided_default;
```

```response title=Response
┌─valid──────────────────────────────────┬─default_value─┬─provided_default─┐
│ 2001:db8:85a3::8a2e:370:7334           │ ::            │ ::1              │
└────────────────────────────────────────┴───────────────┴──────────────────┘
```
"#,
    introduced_in: r#"22.3.0"#,
    categories: r#"IP Address"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOIPV6ORNULL_1AAE09BD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type `IPv6` but returns `NULL` in case of an error.
Like [`to_ipv6`](#to_ipv6) but returns `NULL` instead of throwing an exception on conversion errors.

Supported arguments:
- String representations of IPv6 addresses in standard notation.
- String representations of IPv4 addresses (converted to IPv4-mapped IPv6).
- Binary representations of IPv6 addresses.

Unsupported arguments (return `NULL`):
- Invalid IP address formats.
- Malformed IPv6 addresses.
- Out-of-range values.
- Invalid notation.
"#,
    syntax: r#"to_ipv6_or_null(x)"#,
    arguments: r#"- `x` — A string representation of an IPv6 or IPv4 address. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an IPv6 address if successful, otherwise `NULL`. [`IPv6`](/reference/data-types/ipv6) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_ipv6_or_null('2001:0db8:85a3:0000:0000:8a2e:0370:7334') AS valid_ipv6,
    to_ipv6_or_null('invalid::ip') AS invalid_ipv6
```

```response title=Response
┌─valid_ipv6──────────────────────────┬─invalid_ipv6─┐
│ 2001:db8:85a3::8a2e:370:7334        │         ᴺᵁᴸᴸ │
└─────────────────────────────────────┴──────────────┘
```
"#,
    introduced_in: r#"22.3.0"#,
    categories: r#"IP Address"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOIPV6ORZERO_04D92A6F: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [IPv6](/reference/data-types/ipv6) but returns zero IPv6 address in case of an error.
Like [`to_ipv6`](#to_ipv6) but returns zero IPv6 address (`::`) instead of throwing an exception on conversion errors.

Supported arguments:
- String representations of IPv6 addresses in standard notation.
- String representations of IPv4 addresses (converted to IPv4-mapped IPv6).
- Binary representations of IPv6 addresses.

Unsupported arguments (return zero IPv6):
- Invalid IP address formats.
- Malformed IPv6 addresses.
- Out-of-range values.
"#,
    syntax: r#"to_ipv6_or_zero(x)"#,
    arguments: r#"- `x` — A string representation of an IPv6 or IPv4 address. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an IPv6 address if successful, otherwise zero IPv6 address (`::`).  [`IPv6`](/reference/data-types/ipv6)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_ipv6_or_zero('2001:0db8:85a3:0000:0000:8a2e:0370:7334') AS valid_ipv6,
    to_ipv6_or_zero('invalid::ip') AS invalid_ipv6
```

```response title=Response
┌─valid_ipv6──────────────────────────┬─invalid_ipv6─┐
│ 2001:db8:85a3::8a2e:370:7334        │ ::           │
└─────────────────────────────────────┴──────────────┘
```
"#,
    introduced_in: r#"23.1.0"#,
    categories: r#"IP Address"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOJSONSTRING_FF90F0B0: FunctionDocumentation = FunctionDocumentation {
    description: r#"Serializes a value to JSON text. Numbers are emitted without quotes. Non-finite floating-point values become null. Enum values are emitted as their names. Arrays, tuples, maps, and other supported values are serialized recursively."#,
    syntax: r#"to_json_string(value)"#,
    arguments: r#"- `value` — Value to serialize. Value may be of any data type. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the JSON representation of the value. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT to_json_string(map('key1', 1, 'key2', 2));
```

```text
{"key1":1,"key2":2}
```

```sql
SELECT to_json_string(tuple(1.25, NULL, to_float64('nan'), to_float64('inf')));
```

```text
[1.25,null,null,null]
```
"#,
    introduced_in: r#"21.7.0"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOMINUTE_72FED68F: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the minute component (0-59) of a `Date` or `DateTime` value.
"#,
    syntax: r#"minute(datetime)"#,
    arguments: r#"- `datetime` — Date with time to get the minute from. [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the minute of the hour (0 - 59) of `datetime`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT minute(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─minute(to_datetime('2023-04-21 10:20:30'))─┐
│                                          20 │
└─────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOMODIFIEDJULIANDAYORNULL_32B63DE2: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Similar to [`toModifiedJulianDay()`](#toModifiedJulianDay), but instead of raising exceptions it returns `NULL`.
"#,
    syntax: r#"toModifiedJulianDayOrNull(date)"#,
    arguments: r#"- `date` — Date in text form. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring)"#,
    parameters: r#""#,
    returned_value: r#"Returns the modified Julian day number for valid `date`, otherwise `null`. [`Nullable(Int32)`](/reference/data-types/nullable)"#,
    examples: r#"**Convert date to Modified Julian Day with null handling**

```sql title=Query
SELECT toModifiedJulianDayOrNull('2020-01-01');
SELECT toModifiedJulianDayOrNull('0000-00-00'); -- invalid date, returns NULL
```

```response title=Response
┌─toModifiedJu⋯020-01-01')─┐
│                    58849 │
└──────────────────────────┘
┌─toModifiedJu⋯000-00-00')─┐
│                     ᴺᵁᴸᴸ │
└──────────────────────────┘
```
"#,
    introduced_in: r#"21.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOMONTH_458AC809: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the month component (1-12) of a `Date` or `DateTime` value.
"#,
    syntax: r#"month(datetime)"#,
    arguments: r#"- `datetime` — Date or date with time to get the month from. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the month of the given date/time [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT month(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─month(to_datetime('2023-04-21 10:20:30'))─┐
│                                          4 │
└────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TONULLABLE_ECC08ED0: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts the provided argument type to `Nullable`.
"#,
    syntax: r#"to_nullable(x)"#,
    arguments: r#"- `x` — A value of any non-compound type. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the input value but of `Nullable` type. [`Nullable(Any)`](/reference/data-types/nullable)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT toTypeName(10), toTypeName(to_nullable(10));
```

```response title=Response
┌─toTypeName(10)─┬─toTypeName(to_nullable(10))─┐
│ UInt8          │ Nullable(UInt8)            │
└────────────────┴────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Null"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOPK_5F19ED25: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an array of the approximately most frequent values in the specified column. The resulting array is sorted in descending order of approximate frequency of values (not by the values themselves).

Implements the [Filtered Space-Saving](https://doi.org/10.1016/j.ins.2010.08.024) algorithm for analyzing TopK, based on the reduce-and-combine algorithm from [Parallel Space Saving](https://doi.org/10.1016/j.ins.2015.09.003).

This function does not provide a guaranteed result. In certain situations, errors might occur and it might return frequent values that aren't the most frequent values.

**See Also**

- [topKWeighted](/reference/functions/aggregate-functions/topKWeighted)
- [approx_top_k](/reference/functions/aggregate-functions/approxtopk)
- [approx_top_sum](/reference/functions/aggregate-functions/approxtopsum)
"#,
    syntax: r#"topK(N)(column)
topK(N, load_factor)(column)
topK(N, load_factor, 'counts')(column)"#,
    arguments: r#"- `column` — The name of the column for which to find the most frequent values. [`String`](/reference/data-types/string)"#,
    parameters: r#"- `N` — The number of elements to return. Default value: 10. Maximum value of `N = 65536`. [`UInt64`](/reference/data-types/int-uint)
- `load_factor` — Optional. Defines, how many cells reserved for values. If `uniq(column) > N * load_factor`, result of topK function will be approximate. Default value: 3. [`UInt64`](/reference/data-types/int-uint)
- `counts` — Optional. Defines whether the result should contain an approximate count and error value. [`Bool`](/reference/data-types/boolean)"#,
    returned_value: r#"Returns an array of the approximately most frequent values, sorted in descending order of approximate frequency. [`Array`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT topK(3)(AirlineID) AS res
FROM ontime;
```

```response title=Response
┌─res─────────────────┐
│ [19393,19790,19805] │
└─────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_TOPKWEIGHTED_4BCFAE2F: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns an array of the approximately most frequent values in the specified column.
The resulting array is sorted in descending order of approximate frequency of values (not by the values themselves).
Additionally, the weight of the value is taken into account.

**See Also**

- [topK](/reference/functions/aggregate-functions/topK)
- [approx_top_k](/reference/functions/aggregate-functions/approxtopk)
- [approx_top_sum](/reference/functions/aggregate-functions/approxtopsum)
"#,
    syntax: r#"topKWeighted(N)(column, weight)
topKWeighted(N, load_factor)(column, weight)
topKWeighted(N, load_factor, 'counts')(column, weight)"#,
    arguments: r#"- `column` — The name of the column for which to find the most frequent values. - `weight` — The weight. Every value is accounted `weight` times for frequency calculation. [`UInt64`](/reference/data-types/int-uint)"#,
    parameters: r#"- `N` — The number of elements to return. Default value: 10. [`UInt64`](/reference/data-types/int-uint)
- `load_factor` — Optional. Defines, how many cells reserved for values. If `uniq(column) > N * load_factor`, result of topK function will be approximate. Default value: 3. [`UInt64`](/reference/data-types/int-uint)
- `counts` — Optional. Defines whether the result should contain an approximate count and error value. [`Bool`](/reference/data-types/boolean)"#,
    returned_value: r#"Returns an array of the values with maximum approximate sum of weights. [`Array`](/reference/data-types/array)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT topKWeighted(2)(k, w) FROM
VALUES('k Char, w UInt64', ('y', 1), ('y', 1), ('x', 5), ('y', 1), ('z', 10));
```

```response title=Response
┌─topKWeighted(2)(k, w)──┐
│ ['z','x']              │
└────────────────────────┘
```

**With counts parameter**

```sql title=Query
SELECT topKWeighted(2, 10, 'counts')(k, w)
FROM VALUES('k Char, w UInt64', ('y', 1), ('y', 1), ('x', 5), ('y', 1), ('z', 10));
```

```response title=Response
┌─topKWeighted(2, 10, 'counts')(k, w)─┐
│ [('z',10,0),('x',5,0)]              │
└─────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_TOQUARTER_3AE17A25: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the quarter of the year (1-4) for a given `Date` or `DateTime` value.
"#,
    syntax: r#"quarter(datetime)"#,
    arguments: r#"- `datetime` — Date or date with time to get the quarter of the year from. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the quarter of the year for the given date/time [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT quarter(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─quarter(to_datetime('2023-04-21 10:20:30'))─┐
│                                            2 │
└──────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOSECOND_E3B13C7E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the second component (0-59) of a `DateTime` or `DateTime64` value.
"#,
    syntax: r#"second(datetime)"#,
    arguments: r#"- `datetime` — Date with time to get the second from. [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the second in the minute (0 - 59) of `datetime`. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT second(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─second(to_datetime('2023-04-21 10:20:30'))─┐
│                                          30 │
└─────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOSTARTOFDAY_AAA03C09: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Rounds down a date with time to the start of the day.
"#,
    syntax: r#"start_of_day(datetime)"#,
    arguments: r#"- `datetime` — A date or date with time to round. [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime)"#,
    parameters: r#""#,
    returned_value: r#"Returns the date with time rounded down to the start of the day. [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Round down to the start of the day**

```sql title=Query
SELECT start_of_day(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─start_of_day(to_datetime('2023-04-21 10:20:30'))─┐
│                             2023-04-21 00:00:00 │
└─────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOSTARTOFINTERVAL_BD1A9C48: FunctionDocumentation = FunctionDocumentation {
    description: r#"
This function generalizes other `toStartOf*()` functions with `start_of_interval(date_or_date_with_time, INTERVAL x unit [, time_zone])` syntax.

For example,
- `start_of_interval(t, INTERVAL 1 YEAR)` returns the same as `start_of_year(t)`,
- `start_of_interval(t, INTERVAL 1 MONTH)` returns the same as `start_of_month(t)`,
- `start_of_interval(t, INTERVAL 1 DAY)` returns the same as `start_of_day(t)`,
- `start_of_interval(t, INTERVAL 15 MINUTE)` returns the same as `toStartOfFifteenMinutes(t)`.

The calculation is performed relative to specific points in time:

| Interval    | Start                  |
|-------------|------------------------|
| YEAR        | year 0                 |
| QUARTER     | 1900 Q1                |
| MONTH       | 1900 January           |
| WEEK        | 1970, 1st week (01-05) |
| DAY         | 1970-01-01             |
| HOUR        | (*)                    |
| MINUTE      | 1970-01-01 00:00:00    |
| SECOND      | 1970-01-01 00:00:00    |
| MILLISECOND | 1970-01-01 00:00:00    |
| MICROSECOND | 1970-01-01 00:00:00    |
| NANOSECOND  | 1970-01-01 00:00:00    |
(*) hour intervals are special: the calculation is always performed relative to 00:00:00 (midnight) of the current day. As a result, only
hour values between 1 and 23 are useful.

If unit `WEEK` was specified, `start_of_interval` assumes that weeks start on Monday. Note that this behavior is different from that of function `start_of_week` in which weeks start by default on Sunday.

The second overload emulates TimescaleDB's `time_bucket()` function, respectively PostgreSQL's `date_bin()` function.
"#,
    syntax: r#"start_of_interval(value, INTERVAL x unit[, time_zone])
start_of_interval(value, INTERVAL x unit[, origin[, time_zone]])"#,
    arguments: r#"- `value` — Date or date with time value to round down. [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `x` — Interval length number. - `unit` — Interval unit: YEAR, QUARTER, MONTH, WEEK, DAY, HOUR, MINUTE, SECOND, MILLISECOND, MICROSECOND, NANOSECOND. - `time_zone` — Optional. Time zone name as a string. - `origin` — Optional. Origin point for calculation (second overload only)."#,
    parameters: r#""#,
    returned_value: r#"Returns the start of the interval containing the input value. [`DateTime`](/reference/data-types/datetime)"#,
    examples: r#"**Basic interval rounding**

```sql title=Query
SELECT start_of_interval(to_datetime('2023-01-15 14:30:00'), INTERVAL 1 MONTH)
```

```response title=Response
┌─toStartOfInt⋯alMonth(1))─┐
│               2023-01-01 │
└──────────────────────────┘
```

**Using origin point**

```sql title=Query
SELECT start_of_interval(to_datetime('2023-01-01 14:45:00'), INTERVAL 1 MINUTE, to_datetime('2023-01-01 14:35:30'))
```

```response title=Response
┌─toStartOfInt⋯14:35:30'))─┐
│      2023-01-01 14:44:30 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOSTARTOFMONTH_070B048F: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Rounds down a date or date with time to the first day of the month.
"#,
    syntax: r#"start_of_month(value)"#,
    arguments: r#"- `value` — The date or date with time to round down to the first day of the month. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the first day of the month for the given date or date with time. [`Date`](/reference/data-types/date)"#,
    examples: r#"**Round down to the first day of the month**

```sql title=Query
SELECT start_of_month(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─start_of_month(to_datetime('2023-04-21 10:20:30'))─┐
│                                        2023-04-01 │
└───────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOSTARTOFQUARTER_1B385BCB: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Rounds down a date or date with time to the first day of the quarter. The first day of the quarter is either 1 January, 1 April, 1 July, or 1 October.
"#,
    syntax: r#"start_of_quarter(value)"#,
    arguments: r#"- `value` — The date or date with time to round down to the first day of the quarter. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the first day of the quarter for the given date or date with time. [`Date`](/reference/data-types/date)"#,
    examples: r#"**Round down to the first day of the quarter**

```sql title=Query
SELECT start_of_quarter(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─start_of_quarter(to_datetime('2023-04-21 10:20:30'))─┐
│                                          2023-04-01 │
└─────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOSTARTOFWEEK_9C9048F2: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Rounds a date or date with time down to the nearest Sunday or Monday.
"#,
    syntax: r#"start_of_week(datetime[, mode[, timezone]])"#,
    arguments: r#"- `datetime` — A date or date with time to convert. [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`Date32`](/reference/data-types/date32) or [`DateTime64`](/reference/data-types/datetime64)
- `mode` — Determines the first day of the week as described in the `toWeek()` function. Default `0`. [`UInt8`](/reference/data-types/int-uint)
- `timezone` — The timezone to use for the conversion. If not specified, the server's timezone is used. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the date of the nearest Sunday or Monday on, or prior to, the given date, depending on the mode. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32)"#,
    examples: r#"**Round down to the nearest Sunday or Monday**

```sql title=Query
SELECT
        start_of_week(to_datetime('2023-04-21 10:20:30')), /* a Friday */
        start_of_week(to_datetime('2023-04-21 10:20:30'), 1), /* a Friday */
        start_of_week(to_date('2023-04-24')), /* a Monday */
        start_of_week(to_date('2023-04-24'), 1) /* a Monday */
    FORMAT one_field_per_line
```

```response title=Response
Row 1:
    ──────
    start_of_week(to_datetime('2023-04-21 10:20:30')):      2023-04-17
    start_of_week(to_datetime('2023-04-21 10:20:30'), 1):   2023-04-17
    start_of_week(to_date('2023-04-24')):                   2023-04-24
    start_of_week(to_date('2023-04-24'), 1):                2023-04-24
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOSTARTOFYEAR_74210292: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Rounds down a date or date with time to the first day of the year. Returns the date as a `Date` object.
"#,
    syntax: r#"start_of_year(value)"#,
    arguments: r#"- `value` — The date or date with time to round down. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the first day of the year for the given date/time [`Date`](/reference/data-types/date)"#,
    examples: r#"**Round down to the first day of the year**

```sql title=Query
SELECT start_of_year(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─start_of_year(to_datetime('2023-04-21 10:20:30'))─┐
│                                       2023-01-01 │
└──────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOSTRING_C424B461: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts values to their string representation.
For DateTime arguments, the function can take a second String argument containing the name of the time zone."#,
    syntax: r#"to_string(value[, timezone])"#,
    arguments: r#"- `value` — Value to convert to string. [`Any`](/reference/data-types)
- `timezone` — Optional. Timezone name for DateTime conversion. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a string representation of the input value. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    now() AS ts,
    time_zone,
    to_string(ts, time_zone) AS str_tz_datetime
FROM system.time_zones
WHERE time_zone LIKE 'Europe%'
LIMIT 10
```

```response title=Response
┌──────────────────ts─┬─time_zone─────────┬─str_tz_datetime─────┐
│ 2023-09-08 19:14:59 │ Europe/Amsterdam  │ 2023-09-08 21:14:59 │
│ 2023-09-08 19:14:59 │ Europe/Andorra    │ 2023-09-08 21:14:59 │
│ 2023-09-08 19:14:59 │ Europe/Astrakhan  │ 2023-09-08 23:14:59 │
│ 2023-09-08 19:14:59 │ Europe/Athens     │ 2023-09-08 22:14:59 │
│ 2023-09-08 19:14:59 │ Europe/Belfast    │ 2023-09-08 20:14:59 │
└─────────────────────┴───────────────────┴─────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOSTRINGCUTTOZERO_FAC4176B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Accepts a [String](/reference/data-types/string) or [FixedString](/reference/data-types/fixedstring) argument and returns a String that contains a copy of the original string truncated at the first null byte.

Null bytes (\\0) are considered as string terminators.
This function is useful for processing C-style strings or binary data where null bytes mark the end of meaningful content.
"#,
    syntax: r#"string_before_zero_byte(s)"#,
    arguments: r#"- `s` — String or FixedString to process. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring)"#,
    parameters: r#""#,
    returned_value: r#"Returns a String containing the characters before the first null byte. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    string_before_zero_byte('hello'),
    string_before_zero_byte('hello\0world')
```

```response title=Response
┌─string_before_zero_byte('hello')─┬─string_before_zero_byte('hello\0world')─┐
│ hello                      │ hello                             │
└────────────────────────────┴───────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOTIME_9F8D22DA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to type [Time](/reference/data-types/time).
Supports conversion from String, FixedString, DateTime, DateTime64, or numeric types representing seconds since midnight.
Numeric values outside of the range of the type (`-999:59:59` to `999:59:59`, that is `-3599999` to `3599999` seconds) are saturated to the range boundaries, and non-finite floating-point values (`NaN`, `inf`, `-inf`) cannot be converted and result in an exception.
"#,
    syntax: r#"to_time(x)"#,
    arguments: r#"- `x` — Input value to convert. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`(U)Int*`](/reference/data-types/int-uint) or [`BFloat16`](/reference/data-types/float) or [`Float*`](/reference/data-types/float)"#,
    parameters: r#""#,
    returned_value: r#"Returns the converted value. [`Time`](/reference/data-types/time)"#,
    examples: r#"**DateTime64 to Time conversion**

```sql title=Query
SELECT to_time(to_datetime64('2025-04-15 14:30:25.123', 3))
```

```response title=Response
14:30:25
```

**DateTime to Time conversion**

```sql title=Query
SELECT to_time(to_datetime('2025-04-15 14:30:25'))
```

```response title=Response
14:30:25
```

**Integer (seconds since epoch) to Time conversion**

```sql title=Query
SELECT to_time(to_datetime(52225, 'UTC'))
```

```response title=Response
14:30:25
```
"#,
    introduced_in: r#"25.5.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOTIME64_54F9BEE7: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to type [Time64](/reference/data-types/time64).
Supports conversion from String, FixedString, DateTime64, or numeric types representing seconds since midnight.
Provides sub-second precision for time values, up to `scale` fractional digits.
"#,
    syntax: r#"to_time64(x, scale)"#,
    arguments: r#"- `x` — Input value to convert. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring) or [`DateTime64`](/reference/data-types/datetime64) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `scale` — Precision (number of fractional digits, `0`–`9`) of the resulting `Time64`. [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns the converted value with the requested `scale`. [`Time64`](/reference/data-types/time64)"#,
    examples: r#"**String to Time64 conversion**

```sql title=Query
SET enable_time_time64_type = 1;
SELECT to_time64('14:30:25.123456', 6)
```

```response title=Response
14:30:25.123456
```

**DateTime64 to Time64 conversion**

```sql title=Query
SET enable_time_time64_type = 1;
SELECT to_time64(to_datetime64('2025-04-15 14:30:25.123456', 6), 6)
```

```response title=Response
14:30:25.123456
```

**Float (seconds since midnight) to Time64 conversion**

```sql title=Query
SET enable_time_time64_type = 1;
SELECT to_time64(52225.123456, 6)
```

```response title=Response
14:30:25.123456
```
"#,
    introduced_in: r#"25.6.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOTIME64ORNULL_30F00CFD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type `Time64` but returns `NULL` in case of an error.
Like [`to_time64`](#to_time64) but returns `NULL` instead of throwing an exception on conversion errors.

See also:
- [`to_time64`](#to_time64)
- [`to_time64_or_zero`](#to_time64_or_zero)
"#,
    syntax: r#"to_time64_or_null(x)"#,
    arguments: r#"- `x` — A string representation of a time with subsecond precision. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Time64 value if successful, otherwise `NULL`. [`Time64`](/reference/data-types/time64) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_time64_or_null('12:30:45.123'), to_time64_or_null('invalid')
```

```response title=Response
┌─to_time64_or_null('12:30:45.123')─┬─to_time64_or_null('invalid')─┐
│                   12:30:45.123 │                      ᴺᵁᴸᴸ │
└────────────────────────────────┴───────────────────────────┘
```
"#,
    introduced_in: r#"25.6.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOTIME64ORZERO_A79DF58D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type Time64 but returns `00:00:00.000` in case of an error.
Like [`to_time64`](#to_time64) but returns `00:00:00.000` instead of throwing an exception on conversion errors."#,
    syntax: r#"to_time64_or_zero(x)"#,
    arguments: r#"- `x` — A string representation of a time with subsecond precision. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Time64 value if successful, otherwise `00:00:00.000`. [`Time64`](/reference/data-types/time64)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_time64_or_zero('12:30:45.123'), to_time64_or_zero('invalid')
```

```response title=Response
┌─to_time64_or_zero('12:30:45.123')─┬─to_time64_or_zero('invalid')─┐
│                   12:30:45.123 │              00:00:00.000 │
└────────────────────────────────┴───────────────────────────┘
```
"#,
    introduced_in: r#"25.6.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOTIMEORNULL_0E6E2A5C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type Time but returns `NULL` in case of an error.
Like [`to_time`](#to_time) but returns `NULL` instead of throwing an exception on conversion errors.

See also:
- [`to_time`](#to_time)
- [`to_time_or_zero`](#to_time_or_zero)
"#,
    syntax: r#"to_time_or_null(x)"#,
    arguments: r#"- `x` — A string representation of a time. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Time value if successful, otherwise `NULL`. [`Time`](/reference/data-types/time) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_time_or_null('12:30:45'), to_time_or_null('invalid')
```

```response title=Response
┌─to_time_or_null('12:30:45')─┬─to_time_or_null('invalid')─┐
│                 12:30:45 │                    ᴺᵁᴸᴸ │
└──────────────────────────┴─────────────────────────┘
```
"#,
    introduced_in: r#"25.5.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOTIMEORZERO_0617A899: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type Time but returns `00:00:00` in case of an error.
Like to_time but returns `00:00:00` instead of throwing an exception on conversion errors.
"#,
    syntax: r#"to_time_or_zero(x)"#,
    arguments: r#"- `x` — A string representation of a time. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a Time value if successful, otherwise `00:00:00`. [`Time`](/reference/data-types/time)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_time_or_zero('12:30:45'), to_time_or_zero('invalid')
```

```response title=Response
┌─to_time_or_zero('12:30:45')─┬─to_time_or_zero('invalid')─┐
│                 12:30:45 │                00:00:00 │
└──────────────────────────┴─────────────────────────┘
```
"#,
    introduced_in: r#"25.5.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOTIMEZONE_AB87037C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a `DateTime` or `DateTime64` to the specified time zone.
The internal value (number of unix seconds) of the data doesn't change.
Only the value's time zone attribute and the value's string representation changes.
"#,
    syntax: r#"to_timezone(datetime, timezone)"#,
    arguments: r#"- `date` — The value to convert. [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `timezone` — The target time zone name. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the same timestamp as the input, but with the specified time zone [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_datetime('2019-01-01 00:00:00', 'UTC') AS time_utc,
toTypeName(time_utc) AS type_utc,
to_int32(time_utc) AS int32utc,
to_timezone(time_utc, 'Asia/Yekaterinburg') AS time_yekat,
toTypeName(time_yekat) AS type_yekat,
to_int32(time_yekat) AS int32yekat,
to_timezone(time_utc, 'US/Samoa') AS time_samoa,
toTypeName(time_samoa) AS type_samoa,
to_int32(time_samoa) AS int32samoa
FORMAT one_field_per_line;
```

```response title=Response
Row 1:
──────
time_utc:   2019-01-01 00:00:00
type_utc:   DateTime('UTC')
int32utc:   1546300800
time_yekat: 2019-01-01 05:00:00
type_yekat: DateTime('Asia/Yekaterinburg')
int32yekat: 1546300800
time_samoa: 2018-12-31 13:00:00
type_samoa: DateTime('US/Samoa')
int32samoa: 1546300800
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOTYPENAME_554F088E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the type name of the passed argument.
If `NULL` is passed, the function returns type `Nullable(Nothing)`, which corresponds to the engine's internal `NULL` representation.
"#,
    syntax: r#"toTypeName(x)"#,
    arguments: r#"- `x` — A value of arbitrary type. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the data type name of the input value. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT toTypeName(123)
```

```response title=Response
┌─toTypeName(123)─┐
│ UInt8           │
└─────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Other"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT128_A2E79642: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`UInt128`](/reference/functions/regular-functions/type-conversion-functions#to_uint128).
Throws an exception in case of an error.
The function uses rounding towards zero, meaning it truncates fractional digits of numbers.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported arguments:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint128('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of UInt128, the result over or under flows.
This is not considered an error.
:::

See also:
- [`to_uint128_or_zero`](#to_uint128_or_zero).
- [`to_uint128_or_null`](#to_uint128_or_null).
- [`to_uint128_or_default`](#to_uint128_or_default).
"#,
    syntax: r#"to_uint128(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 128-bit unsigned integer value. [`UInt128`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint128(128),
    to_uint128(128.8),
    to_uint128('128')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint128(128):   128
to_uint128(128.8): 128
to_uint128('128'): 128
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT128ORDEFAULT_840C7DC3: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint128`](#to_uint128), this function converts an input value to a value of type [`UInt128`](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_uint128_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`UInt128`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt128 if successful, otherwise returns the default value if passed, or 0 if not. [`UInt128`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_uint128_or_default('128', CAST('0', 'UInt128'))
```

```response title=Response
128
```

**Failed conversion**

```sql title=Query
SELECT to_uint128_or_default('abc', CAST('0', 'UInt128'))
```

```response title=Response
0
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT128ORNULL_8233C473: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint128`](#to_uint128), this function converts an input value to a value of type [`UInt128`](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `NULL`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint128_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt128`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint128`](#to_uint128).
- [`to_uint128_or_zero`](#to_uint128_or_zero).
- [`to_uint128_or_default`](#to_uint128_or_default).
"#,
    syntax: r#"to_uint128_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt128, otherwise `NULL` if the conversion is unsuccessful. [`UInt128`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint128_or_null('128'),
    to_uint128_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint128_or_null('128'): 128
to_uint128_or_null('abc'): \N
```
"#,
    introduced_in: r#"21.6.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT128ORZERO_4140EA77: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint128`](#to_uint128), this function converts an input value to a value of type [`UInt128`](/reference/data-types/int-uint) but returns `0` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `0`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint128_or_zero('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt128`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint128`](#to_uint128).
- [`to_uint128_or_null`](#to_uint128_or_null).
- [`to_uint128_or_default`](#to_uint128_or_default).
"#,
    syntax: r#"to_uint128_or_zero(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt128, otherwise `0` if the conversion is unsuccessful. [`UInt128`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint128_or_zero('128'),
    to_uint128_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint128_or_zero('128'): 128
to_uint128_or_zero('abc'): 0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT16_9E543EF4: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`UInt16`](/reference/data-types/int-uint).
Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported arguments:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint16('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt16`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
For example: `SELECT to_uint16(65536) == 0;`.
:::

:::note
The function uses [rounding towards zero](https://en.wikipedia.org/wiki/Rounding#Rounding_towards_zero), meaning it truncates fractional digits of numbers.
:::

See also:
- [`to_uint16_or_zero`](#to_uint16_or_zero).
- [`to_uint16_or_null`](#to_uint16_or_null).
- [`to_uint16_or_default`](#to_uint16_or_default).
"#,
    syntax: r#"to_uint16(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 16-bit unsigned integer value. [`UInt16`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint16(16),
    to_uint16(16.16),
    to_uint16('16')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint16(16):    16
to_uint16(16.16): 16
to_uint16('16'):  16
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT16ORDEFAULT_B808D3A9: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint16`](#to_uint16), this function converts an input value to a value of type [UInt16](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_uint16_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`UInt16`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt16 if successful, otherwise returns the default value if passed, or 0 if not. [`UInt16`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_uint16_or_default('16', CAST('0', 'UInt16'))
```

```response title=Response
16
```

**Failed conversion**

```sql title=Query
SELECT to_uint16_or_default('abc', CAST('0', 'UInt16'))
```

```response title=Response
0
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT16ORNULL_FE81C5D9: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint16`](#to_uint16), this function converts an input value to a value of type [`UInt16`](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int8/16/32/128/256.

Unsupported arguments (return `NULL`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint16_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt16`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint16`](#to_uint16).
- [`to_uint16_or_zero`](#to_uint16_or_zero).
- [`to_uint16_or_default`](#to_uint16_or_default).
"#,
    syntax: r#"to_uint16_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type `UInt16`, otherwise `NULL` if the conversion is unsuccessful. [`UInt16`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint16_or_null('16'),
    to_uint16_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint16_or_null('16'):  16
to_uint16_or_null('abc'): \N
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT16ORZERO_2E7D9923: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint16`](#to_uint16), this function converts an input value to a value of type [`UInt16`](/reference/data-types/int-uint) but returns `0` in case of an error.

Supported arguments:
- String representations of (U)Int8/16/32/128/256.

Unsupported arguments (return `0`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint16_or_zero('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt16`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint16`](#to_uint16).
- [`to_uint16_or_null`](#to_uint16_or_null).
- [`to_uint16_or_default`](#to_uint16_or_default).
"#,
    syntax: r#"to_uint16_or_zero(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt16, otherwise `0` if the conversion is unsuccessful. [`UInt16`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint16_or_zero('16'),
    to_uint16_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint16_or_zero('16'):  16
to_uint16_or_zero('abc'): 0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT256_C0BB7C9A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type UInt256.
Throws an exception in case of an error.
The function uses rounding towards zero, meaning it truncates fractional digits of numbers.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported arguments:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint256('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of UInt256, the result over or under flows.
This is not considered an error.
:::

See also:
- [`to_uint256_or_zero`](#to_uint256_or_zero).
- [`to_uint256_or_null`](#to_uint256_or_null).
- [`to_uint256_or_default`](#to_uint256_or_default).
"#,
    syntax: r#"to_uint256(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 256-bit unsigned integer value. [`UInt256`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint256(256),
    to_uint256(256.256),
    to_uint256('256')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint256(256):     256
to_uint256(256.256): 256
to_uint256('256'):   256
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT256ORDEFAULT_A4CA2483: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint256`](#to_uint256), this function converts an input value to a value of type [UInt256](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_uint256_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`UInt256`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt256 if successful, otherwise returns the default value if passed, or 0 if not. [`UInt256`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_uint256_or_default('-256', CAST('0', 'UInt256'))
```

```response title=Response
0
```

**Failed conversion**

```sql title=Query
SELECT to_uint256_or_default('abc', CAST('0', 'UInt256'))
```

```response title=Response
0
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT256ORNULL_FD86C689: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint256`](#to_uint256), this function converts an input value to a value of type [`UInt256`](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `NULL`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint256_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt256`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint256`](#to_uint256).
- [`to_uint256_or_zero`](#to_uint256_or_zero).
- [`to_uint256_or_default`](#to_uint256_or_default).
"#,
    syntax: r#"to_uint256_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt256, otherwise `NULL` if the conversion is unsuccessful. [`UInt256`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint256_or_null('256'),
    to_uint256_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint256_or_null('256'): 256
to_uint256_or_null('abc'): \N
```
"#,
    introduced_in: r#"20.8.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT256ORZERO_020E6398: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint256`](#to_uint256), this function converts an input value to a value of type [`UInt256`](/reference/data-types/int-uint) but returns `0` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `0`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint256_or_zero('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt256`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint256`](#to_uint256).
- [`to_uint256_or_null`](#to_uint256_or_null).
- [`to_uint256_or_default`](#to_uint256_or_default).
"#,
    syntax: r#"to_uint256_or_zero(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt256, otherwise `0` if the conversion is unsuccessful. [`UInt256`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint256_or_zero('256'),
    to_uint256_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint256_or_zero('256'): 256
to_uint256_or_zero('abc'): 0
```
"#,
    introduced_in: r#"20.8.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT32_521E624E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`UInt32`](/reference/data-types/int-uint).
Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported arguments:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint32('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt32`](/reference/data-types/int-uint), the result over or under flows.
This is not considered an error.
For example: `SELECT to_uint32(4294967296) == 0;`
:::

:::note
The function uses [rounding towards zero](https://en.wikipedia.org/wiki/Rounding#Rounding_towards_zero), meaning it truncates fractional digits of numbers.
:::

See also:
- [`to_uint32_or_zero`](#to_uint32_or_zero).
- [`to_uint32_or_null`](#to_uint32_or_null).
- [`to_uint32_or_default`](#to_uint32_or_default).
"#,
    syntax: r#"to_uint32(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 32-bit unsigned integer value. [`UInt32`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint32(32),
    to_uint32(32.32),
    to_uint32('32')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint32(32):    32
to_uint32(32.32): 32
to_uint32('32'):  32
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT32ORDEFAULT_04923F18: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint32`](#to_uint32), this function converts an input value to a value of type [UInt32](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_uint32_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`UInt32`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt32 if successful, otherwise returns the default value if passed, or 0 if not. [`UInt32`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_uint32_or_default('32', CAST('0', 'UInt32'))
```

```response title=Response
32
```

**Failed conversion**

```sql title=Query
SELECT to_uint32_or_default('abc', CAST('0', 'UInt32'))
```

```response title=Response
0
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT32ORNULL_B59E931C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint32`](#to_uint32), this function converts an input value to a value of type [`UInt32`](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int8/16/32/128/256.

Unsupported arguments (return `NULL`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint32_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt32`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint32`](#to_uint32).
- [`to_uint32_or_zero`](#to_uint32_or_zero).
- [`to_uint32_or_default`](#to_uint32_or_default).
"#,
    syntax: r#"to_uint32_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type `UInt32`, otherwise `NULL` if the conversion is unsuccessful. [`UInt32`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint32_or_null('32'),
    to_uint32_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint32_or_null('32'):  32
to_uint32_or_null('abc'): \N
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT32ORZERO_1FEF62AA: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint32`](#to_uint32), this function converts an input value to a value of type [`UInt32`](/reference/data-types/int-uint) but returns `0` in case of an error.

Supported arguments:
- String representations of (U)Int8/16/32/128/256.

Unsupported arguments (return `0`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint32_or_zero('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt32`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint32`](#to_uint32).
- [`to_uint32_or_null`](#to_uint32_or_null).
- [`to_uint32_or_default`](#to_uint32_or_default).
"#,
    syntax: r#"to_uint32_or_zero(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt32, otherwise `0` if the conversion is unsuccessful. [`UInt32`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint32_or_zero('32'),
    to_uint32_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint32_or_zero('32'):  32
to_uint32_or_zero('abc'): 0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT64_B672C35C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`UInt64`](/reference/data-types/int-uint).
Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported types:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint64('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt64`](/reference/data-types/int-uint), the result over or under flows.
This is not considered an error.
For example: `SELECT to_uint64(18446744073709551616) == 0;`
:::

:::note
The function uses [rounding towards zero](https://en.wikipedia.org/wiki/Rounding#Rounding_towards_zero), meaning it truncates fractional digits of numbers.
:::

See also:
- [`to_uint64_or_zero`](#to_uint64_or_zero).
- [`to_uint64_or_null`](#to_uint64_or_null).
- [`to_uint64_or_default`](#to_uint64_or_default).
"#,
    syntax: r#"to_uint64(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns a 64-bit unsigned integer value. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint64(64),
    to_uint64(64.64),
    to_uint64('64')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint64(64):    64
to_uint64(64.64): 64
to_uint64('64'):  64
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT64ORDEFAULT_30247F70: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint64`](#to_uint64), this function converts an input value to a value of type [UInt64](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_uint64_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`UInt64`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt64 if successful, otherwise returns the default value if passed, or 0 if not. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_uint64_or_default('64', CAST('0', 'UInt64'))
```

```response title=Response
64
```

**Failed conversion**

```sql title=Query
SELECT to_uint64_or_default('abc', CAST('0', 'UInt64'))
```

```response title=Response
0
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT64ORNULL_81CAAA8C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint64`](#to_uint64), this function converts an input value to a value of type [`UInt64`](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `NULL`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint64_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt64`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint64`](#to_uint64).
- [`to_uint64_or_zero`](#to_uint64_or_zero).
- [`to_uint64_or_default`](#to_uint64_or_default).
"#,
    syntax: r#"to_uint64_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt64, otherwise `NULL` if the conversion is unsuccessful. [`UInt64`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint64_or_null('64'),
    to_uint64_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint64_or_null('64'):  64
to_uint64_or_null('abc'): \N
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT64ORZERO_82D3AB05: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint64`](#to_uint64), this function converts an input value to a value of type [`UInt64`](/reference/data-types/int-uint) but returns `0` in case of an error.

Supported arguments:
- String representations of (U)Int*.

Unsupported arguments (return `0`):
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint64_or_zero('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt64`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint64`](#to_uint64).
- [`to_uint64_or_null`](#to_uint64_or_null).
- [`to_uint64_or_default`](#to_uint64_or_default).
"#,
    syntax: r#"to_uint64_or_zero(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt64, otherwise `0` if the conversion is unsuccessful. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint64_or_zero('64'),
    to_uint64_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint64_or_zero('64'):  64
to_uint64_or_zero('abc'): 0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT8_4D4D6ED5: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [`UInt8`](/reference/data-types/int-uint).
Throws an exception in case of an error.

Supported arguments:
- Values or string representations of type (U)Int*.
- Values of type Float*.

Unsupported arguments:
- String representations of Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint8('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [UInt8](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
For example: `SELECT to_uint8(256) == 0;`.
:::

:::note
The function uses [rounding towards zero](https://en.wikipedia.org/wiki/Rounding#Rounding_towards_zero), meaning it truncates fractional digits of numbers.
:::

See also:
- [`to_uint8_or_zero`](#to_uint8_or_zero).
- [`to_uint8_or_null`](#to_uint8_or_null).
- [`to_uint8_or_default`](#to_uint8_or_default).
"#,
    syntax: r#"to_uint8(expr)"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`Expression`](/reference/data-types/special-data-types/expression)"#,
    parameters: r#""#,
    returned_value: r#"Returns an 8-bit unsigned integer value. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint8(8),
    to_uint8(8.8),
    to_uint8('8')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint8(8):   8
to_uint8(8.8): 8
to_uint8('8'): 8
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT8ORDEFAULT_E58FF974: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint8`](#to_uint8), this function converts an input value to a value of type [UInt8](/reference/data-types/int-uint) but returns the default value in case of an error.
If no `default` value is passed then `0` is returned in case of an error.
"#,
    syntax: r#"to_uint8_or_default(expr[, default])"#,
    arguments: r#"- `expr` — Expression returning a number or a string representation of a number. [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float)
- `default` — Optional. The default value to return if parsing is unsuccessful. [`UInt8`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt8 if successful, otherwise returns the default value if passed, or 0 if not. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Successful conversion**

```sql title=Query
SELECT to_uint8_or_default('8', CAST('0', 'UInt8'))
```

```response title=Response
8
```

**Failed conversion**

```sql title=Query
SELECT to_uint8_or_default('abc', CAST('0', 'UInt8'))
```

```response title=Response
0
```
"#,
    introduced_in: r#"21.11.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT8ORNULL_1668B54A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint8`](#to_uint8), this function converts an input value to a value of type [`UInt8`](/reference/data-types/int-uint) but returns `NULL` in case of an error.

Supported arguments:
- String representations of (U)Int8/16/32/128/256.

Unsupported arguments (return `NULL`):
- String representations of ordinary Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint8_or_null('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt8`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint8`](#to_uint8).
- [`to_uint8_or_zero`](#to_uint8_or_zero).
- [`to_uint8_or_default`](#to_uint8_or_default).
"#,
    syntax: r#"to_uint8_or_null(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt8, otherwise `NULL` if the conversion is unsuccessful. [`UInt8`](/reference/data-types/int-uint) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint8_or_null('42'),
    to_uint8_or_null('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint8_or_null('42'):  42
to_uint8_or_null('abc'): \N
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUINT8ORZERO_D314080A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`to_uint8`](#to_uint8), this function converts an input value to a value of type [`UInt8`](/reference/data-types/int-uint) but returns `0` in case of an error.

Supported arguments:
- String representations of (U)Int8/16/32/128/256.

Unsupported arguments (return `0`):
- String representations of ordinary Float* values, including `NaN` and `Inf`.
- String representations of binary and hexadecimal values, e.g. `SELECT to_uint8_or_zero('0xc0fe');`.

:::note
If the input value cannot be represented within the bounds of [`UInt8`](/reference/data-types/int-uint), overflow or underflow of the result occurs.
This is not considered an error.
:::

See also:
- [`to_uint8`](#to_uint8).
- [`to_uint8_or_null`](#to_uint8_or_null).
- [`to_uint8_or_default`](#to_uint8_or_default).
"#,
    syntax: r#"to_uint8_or_zero(x)"#,
    arguments: r#"- `x` — A String representation of a number. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a value of type UInt8, otherwise `0` if the conversion is unsuccessful. [`UInt8`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uint8_or_zero('-8'),
    to_uint8_or_zero('abc')
FORMAT one_field_per_line
```

```response title=Response
Row 1:
──────
to_uint8_or_zero('-8'):  0
to_uint8_or_zero('abc'): 0
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUNIXTIMESTAMP_408AFF68: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a `String`, `Date`, or `DateTime` to a Unix timestamp (seconds since `1970-01-01 00:00:00 UTC`) as `UInt32`.
"#,
    syntax: r#"to_unix_timestamp(date[, timezone])"#,
    arguments: r#"- `date` — Value to convert. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64) or [`String`](/reference/data-types/string)
- `timezone` — Optional. Timezone to use for conversion. If not specified, the server's timezone is used. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the Unix timestamp. [`UInt32`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
'2017-11-05 08:07:47' AS dt_str,
to_unix_timestamp(dt_str) AS from_str,
to_unix_timestamp(dt_str, 'Asia/Tokyo') AS from_str_tokyo,
to_unix_timestamp(to_datetime(dt_str)) AS from_datetime,
to_unix_timestamp(to_datetime64(dt_str, 0)) AS from_datetime64,
to_unix_timestamp(to_date(dt_str)) AS from_date,
to_unix_timestamp(to_date32(dt_str)) AS from_date32
FORMAT one_field_per_line;
```

```response title=Response
Row 1:
──────
dt_str:          2017-11-05 08:07:47
from_str:        1509869267
from_str_tokyo:  1509836867
from_datetime:   1509869267
from_datetime64: 1509869267
from_date:       1509840000
from_date32:     1509840000
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUUID_CF4EDD39: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a String value to a UUID value.
"#,
    syntax: r#"to_uuid(string)"#,
    arguments: r#"- `string` — UUID as a string. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring)"#,
    parameters: r#""#,
    returned_value: r#"Returns a UUID from the string representation of the UUID. [`UUID`](/reference/data-types/uuid)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT to_uuid('61f0c404-5cb3-11e7-907b-a6006ad3dba0') AS uuid
```

```response title=Response
┌─────────────────────────────────uuid─┐
│ 61f0c404-5cb3-11e7-907b-a6006ad3dba0 │
└──────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUUIDORDEFAULT_D9619964: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a String value to UUID type. If the conversion fails, returns a default UUID value instead of throwing an error.

This function attempts to parse a string of 36 characters in the standard UUID format (xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx).
If the string cannot be converted to a valid UUID, the function returns the provided default UUID value.
"#,
    syntax: r#"to_uuid_or_default(string, default)"#,
    arguments: r#"- `string` — String of 36 characters or FixedString(36) to be converted to UUID. - `default` — UUID value to be returned if the first argument cannot be converted to UUID type."#,
    parameters: r#""#,
    returned_value: r#"Returns the converted UUID if successful, or the default UUID if conversion fails. [`UUID`](/reference/data-types/uuid)"#,
    examples: r#"**Successful conversion returns the parsed UUID**

```sql title=Query
SELECT to_uuid_or_default('61f0c404-5cb3-11e7-907b-a6006ad3dba0', to_uuid('59f0c404-5cb3-11e7-907b-a6006ad3dba0'));
```

```response title=Response
┌─to_uuid_or_default('61f0c404-5cb3-11e7-907b-a6006ad3dba0', to_uuid('59f0c404-5cb3-11e7-907b-a6006ad3dba0'))─┐
│ 61f0c404-5cb3-11e7-907b-a6006ad3dba0                                                                    │
└─────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

**Failed conversion returns the default UUID**

```sql title=Query
SELECT to_uuid_or_default('-----61f0c404-5cb3-11e7-907b-a6006ad3dba0', to_uuid('59f0c404-5cb3-11e7-907b-a6006ad3dba0'));
```

```response title=Response
┌─to_uuid_or_default('-----61f0c404-5cb3-11e7-907b-a6006ad3dba0', to_uuid('59f0c404-5cb3-11e7-907b-a6006ad3dba0'))─┐
│ 59f0c404-5cb3-11e7-907b-a6006ad3dba0                                                                         │
└──────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```
"#,
    introduced_in: r#"21.1.0"#,
    categories: r#"UUID"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUUIDORNULL_AA2ADD7A: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type `UUID` but returns `NULL` in case of an error.

Like [`to_uuid`](/reference/functions/regular-functions/type-conversion-functions#to_uuid) but returns `NULL` instead of throwing an exception on conversion errors.

Supported arguments:
- String representations of UUID in standard format (8-4-4-4-12 hexadecimal digits).
- String representations of UUID without hyphens (32 hexadecimal digits).

Unsupported arguments (return `NULL`):
- Invalid string formats.
- Non-string types.
- Malformed UUIDs.
"#,
    syntax: r#"to_uuid_or_null(x)"#,
    arguments: r#"- `x` — A string representation of a UUID. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a UUID value if successful, otherwise `NULL`. [`UUID`](/reference/data-types/uuid) or [`NULL`](/reference/syntax#null)"#,
    examples: r#"**Usage examples**

```sql title=Query
SELECT
    to_uuid_or_null('550e8400-e29b-41d4-a716-446655440000') AS valid_uuid,
    to_uuid_or_null('invalid-uuid') AS invalid_uuid
```

```response title=Response
┌─valid_uuid───────────────────────────┬─invalid_uuid─┐
│ 550e8400-e29b-41d4-a716-446655440000 │         ᴺᵁᴸᴸ │
└──────────────────────────────────────┴──────────────┘
```
"#,
    introduced_in: r#"20.12.0"#,
    categories: r#"UUID"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOUUIDORZERO_682D0EE9: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts an input value to a value of type [UUID](/reference/data-types/uuid) but returns zero UUID in case of an error.
Like [`to_uuid`](/reference/functions/regular-functions/type-conversion-functions#to_uuid) but returns zero UUID (`00000000-0000-0000-0000-000000000000`) instead of throwing an exception on conversion errors.

Supported arguments:
- String representations of UUID in standard format (8-4-4-4-12 hexadecimal digits).
- String representations of UUID without hyphens (32 hexadecimal digits).

Unsupported arguments (return zero UUID):
- Invalid string formats.
- Non-string types.
"#,
    syntax: r#"to_uuid_or_zero(x)"#,
    arguments: r#"- `x` — A string representation of a UUID. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a UUID value if successful, otherwise zero UUID (`00000000-0000-0000-0000-000000000000`). [`UUID`](/reference/data-types/uuid)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT
    to_uuid_or_zero('550e8400-e29b-41d4-a716-446655440000') AS valid_uuid,
    to_uuid_or_zero('invalid-uuid') AS invalid_uuid
```

```response title=Response
┌─valid_uuid───────────────────────────┬─invalid_uuid─────────────────────────┐
│ 550e8400-e29b-41d4-a716-446655440000 │ 00000000-0000-0000-0000-000000000000 │
└──────────────────────────────────────┴──────────────────────────────────────┘
```
"#,
    introduced_in: r#"20.12.0"#,
    categories: r#"Type Conversion"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOYEAR_25CFB675: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the year component (AD) of a `Date` or `DateTime` value.
"#,
    syntax: r#"year(datetime)"#,
    arguments: r#"- `datetime` — Date or date with time to get the year from. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)"#,
    parameters: r#""#,
    returned_value: r#"Returns the year of the given Date or DateTime [`UInt16`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT year(to_datetime('2023-04-21 10:20:30'))
```

```response title=Response
┌─year(to_datetime('2023-04-21 10:20:30'))─┐
│                                     2023  │
└───────────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOYYYYMM_82A4157E: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a date or date with time to a `UInt32` number containing the year and month number (YYYY * 100 + MM).
Accepts a second optional timezone argument. If provided, the timezone must be a string constant.

This function is the opposite of function `YYYYMMDDToDate()`.
"#,
    syntax: r#"to_yyyymm(datetime[, timezone])"#,
    arguments: r#"- `datetime` — A date or date with time to convert. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `timezone` — Optional. Timezone for the conversion. If provided, the timezone must be a string constant. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a UInt32 number containing the year and month number (YYYY * 100 + MM). [`UInt32`](/reference/data-types/int-uint)"#,
    examples: r#"**Convert current date to YYYYMM format**

```sql title=Query
SELECT to_yyyymm(now(), 'US/Eastern')
```

```response title=Response
┌─to_yyyymm(now(), 'US/Eastern')─┐
│                        202303 │
└───────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOYYYYMMDD_F028B436: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a date or date with time to a `UInt32` number containing the year and month number (YYYY * 10000 + MM * 100 + DD). Accepts a second optional timezone argument. If provided, the timezone must be a string constant.
"#,
    syntax: r#"to_yyyymmdd(datetime[, timezone])"#,
    arguments: r#"- `datetime` — A date or date with time to convert. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `timezone` — Optional. Timezone for the conversion. If provided, the timezone must be a string constant. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a `UInt32` number containing the year, month and day (YYYY * 10000 + MM * 100 + DD). [`UInt32`](/reference/data-types/int-uint)"#,
    examples: r#"**Convert current date to YYYYMMDD format**

```sql title=Query
SELECT to_yyyymmdd(now(), 'US/Eastern')
```

```response title=Response
┌─to_yyyymmdd(now(), 'US/Eastern')─┐
│                        20230302 │
└─────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TOYYYYMMDDHHMMSS_DC10F9D0: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a date or date with time to a `UInt64` number containing the year and month number (YYYY * 10000000000 + MM * 100000000 + DD * 1000000 + hh * 10000 + mm * 100 + ss).
Accepts a second optional timezone argument. If provided, the timezone must be a string constant.
"#,
    syntax: r#"to_yyyymmdd_hhmmss(datetime[, timezone])"#,
    arguments: r#"- `datetime` — Date or date with time to convert. [`Date`](/reference/data-types/date) or [`Date32`](/reference/data-types/date32) or [`DateTime`](/reference/data-types/datetime) or [`DateTime64`](/reference/data-types/datetime64)
- `timezone` — Optional. Timezone for the conversion. If provided, the timezone must be a string constant. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a `UInt64` number containing the year, month, day, hour, minute and second (YYYY * 10000000000 + MM * 100000000 + DD * 1000000 + hh * 10000 + mm * 100 + ss). [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Convert current date and time to YYYYMMDDhhmmss format**

```sql title=Query
SELECT to_yyyymmdd_hhmmss(now(), 'US/Eastern')
```

```response title=Response
┌─to_yyyymmdd_hhmmss(now(), 'US/Eastern')─┐
│                        20230302112209 │
└───────────────────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TRUNC_DE501066: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`floor`](#floor) but returns the rounded number with the largest absolute value less than or equal to that of `x`."#,
    syntax: r#"trunc(x[, N])"#,
    arguments: r#"- `x` — The value to round. [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`(U)Int*`](/reference/data-types/int-uint)
- `N` — Optional. The number of decimal places to round to. Defaults to zero, which means rounding to an integer. [`(U)Int*`](/reference/data-types/int-uint)"#,
    parameters: r#""#,
    returned_value: r#"Returns a rounded number of the same type as `x`. [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal) or [`(U)Int*`](/reference/data-types/int-uint)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT trunc(123.499, 1) AS res;
```

```response title=Response
┌───res─┐
│ 123.4 │
└───────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Rounding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TRYBASE64DECODE_483EEB16: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Like [`base64_decode`](#base64_decode), but returns an empty string in case of error."#,
    syntax: r#"base64_decode_or_empty(encoded)"#,
    arguments: r#"- `encoded` — String column or constant to decode. If the string is not valid Base64-encoded, returns an empty string in case of error. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns a string containing the decoded value of the argument. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT base64_decode_or_empty('ZGF0YXN0cmVhbQ==');
```

```text
datastream
```
"#,
    introduced_in: r#"18.16.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TUPLE_0636F7C1: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns a tuple by grouping input arguments.

For columns C1, C2, ... with the types T1, T2, ..., it returns a named Tuple(C1 T1, C2 T2, ...) type tuple containing these columns if their names are unique and can be treated as unquoted identifiers, otherwise a Tuple(T1, T2, ...) is returned. There is no cost to execute the function.
Tuples are normally used as intermediate values for an argument of IN operators, or for creating a list of formal parameters of lambda functions. Tuples can't be written to a table.

The function implements the operator `(x, y, ...)`."#,
    syntax: r#"tuple([t1[, t2[ ...]])"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#"**typical**

```sql title=Query
SELECT tuple(1, 2)
```

```response title=Response
(1,2)
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Tuple"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TUPLEELEMENT_D1C5A01D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Extracts an element from a tuple by index or name.

For access by index, an 1-based numeric index is expected.
For access by name, the element name can be provided as a string (works only for named tuples).

Negative indexes are supported. In this case, the corresponding element is selected, numbered from the end. For example, `tuple.-1` is the last element in the tuple.

An optional third argument specifies a default value which is returned instead of throwing an exception when the accessed element does not exist.
All arguments must be constants.

This function has zero runtime cost and implements the operators `x.index` and `x.name`."#,
    syntax: r#"tuple_element(tuple, index|name[, default_value])"#,
    arguments: r#"- `tuple` — A tuple or array of tuples. [`Tuple(T)`](/reference/data-types/tuple) or [`Array(Tuple(T))`](/reference/data-types/array)
- `index` — Column index, starting from 1. [`const UInt8/16/32/64`](/reference/data-types/int-uint)
- `name` — Name of the element. [`const String`](/reference/data-types/string)
- `default_value` — Default value returned when index is out of bounds or element doesn't exist. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns the element at the specified index or name. [`Any`](/reference/data-types)"#,
    examples: r#"**Index access**

```sql title=Query
SELECT tuple_element((1, 'hello'), 2)
```

```response title=Response
hello
```

**Negative indexing**

```sql title=Query
SELECT tuple_element((1, 'hello'), -1)
```

```response title=Response
hello
```

**Named tuple with table**

```sql title=Query
CREATE TABLE example (values Tuple(name String, age UInt32)) ENGINE = MemoryStore;
INSERT INTO example VALUES (('Alice', 30));
SELECT tuple_element(values, 'name') FROM example;
```

```response title=Response
Alice
```

**With default value**

```sql title=Query
SELECT tuple_element((1, 2), 5, 'not_found')
```

```response title=Response
not_found
```

**Operator syntax**

```sql title=Query
SELECT (1, 'hello').2
```

```response title=Response
hello
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Tuple"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_UNHEX_DEF8EC5C: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Performs the opposite operation of [`hex_encode`](#hex_encode). It interprets each pair of hexadecimal digits (in the argument) as a number and converts
it to the byte represented by the number. The returned value is a binary string (BLOB).

If you want to convert the result to a number, you can use the `reverse` and `reinterpretAs<Type>` functions.

:::note
The console interprets strings as UTF-8.
This may cause that values returned by `hex_encode` to be displayed surprisingly.
:::

Supports both uppercase and lowercase letters `A-F`.
The number of hexadecimal digits does not have to be even.
If it is odd, the last digit is interpreted as the least significant half of the `00-0F` byte.
If the argument string contains anything other than hexadecimal digits, some implementation-defined result is returned (an exception isn't thrown).
For a numeric argument the inverse of hex_encode(N) is not performed by hex_decode()."#,
    syntax: r#"hex_decode(arg)"#,
    arguments: r#"- `arg` — A string containing any number of hexadecimal digits. [`String`](/reference/data-types/string) or [`FixedString`](/reference/data-types/fixedstring)"#,
    parameters: r#""#,
    returned_value: r#"Returns a binary string (BLOB). [`String`](/reference/data-types/string)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT hex_decode('303132'), hex_decode('4D7953514C')
```

```response title=Response
┌─hex_decode('303132')─┬─hex_decode('4D7953514C')─┐
│ 012             │ MySQL               │
└─────────────────┴─────────────────────┘
```

**Convert to number**

```sql title=Query
SELECT reinterpretAsUInt64(reverse(hex_decode('FFF'))) AS num
```

```response title=Response
┌──num─┐
│ 4095 │
└──────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Encoding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_UNIQ_CEB6B355: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the approximate number of different values of the argument.

The function uses an adaptive sampling algorithm. For the calculation state, the function uses a sample of element hash values up to 65536. This algorithm is very accurate and very efficient on the CPU. When the query contains several of these functions, using uniq is almost as fast as using other aggregate functions.

<details>
<summary>Implementation details</summary>

This function calculates a hash for all parameters in the aggregate, then uses it in calculations.
It uses an adaptive sampling algorithm.
For the calculation state, the function uses a sample of element hash values up to 65536.
This algorithm is very accurate and very efficient on the CPU.
When the query contains several of these functions, using `uniq` is almost as fast as using other aggregate functions.

</details>

:::tip
We recommend using this function over other variants in almost all scenarios.
:::
"#,
    syntax: r#"uniq(x[, ...])"#,
    arguments: r#"- `x` — The function takes a variable number of parameters. [`Tuple(T)`](/reference/data-types/tuple) or [`Array(T)`](/reference/data-types/array) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns a UInt64-type number representing the approximate number of different values. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Example usage**

```sql title=Query
CREATE TABLE example_table (
    id UInt32,
    category String,
    value Float64
) ENGINE = MemoryStore;

INSERT INTO example_table VALUES
(1, 'A', 10.5),
(2, 'B', 20.3),
(3, 'A', 15.7),
(4, 'C', 8.9),
(5, 'B', 12.1),
(6, 'A', 18.4);

SELECT uniq(category) as unique_categories
FROM example_table;
```

```response title=Response
┌─unique_categories─┐
│                 3 │
└───────────────────┘
```

**Multiple arguments**

```sql title=Query
SELECT uniq(category, value) as unique_combinations
FROM example_table;
```

```response title=Response
┌─unique_combinations─┐
│                   6 │
└─────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_UNIQCOMBINED_E0E775FB: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the approximate number of different argument values.
It provides the result deterministically (it does not depend on the query processing order).

:::note
Since it uses a 32-bit hash for non-String types, the result will have very high error for cardinalities significantly larger than `UINT_MAX` (the error will raise quickly after a few tens of billions of distinct values).
In the case cardinalities are larger than `UINT_MAX`, you should use [`uniqCombined64`](/reference/functions/aggregate-functions/uniqCombined64) instead.
:::

Compared to the uniq function, the uniqCombined function:
- Consumes several times less memory
- Calculates with several times higher accuracy
- Usually has slightly lower performance. In some scenarios, uniqCombined can perform better than uniq, for example, with distributed queries that transmit a large number of aggregation states over the network

<details>
<summary>Implementation details</summary>
This function calculates a hash (64-bit hash for String and 32-bit otherwise) for all parameters in the aggregate, then uses it in calculations.
It uses a combination of three algorithms: array, hash table, and HyperLogLog with an error correction table:
- For a small number of distinct elements, an array is used
- When the set size is larger, a hash table is used
- For a larger number of elements, HyperLogLog is used, which will occupy a fixed amount of memory
</details>
"#,
    syntax: r#"uniqCombined(HLL_precision)(x[, ...])
uniqCombined(x[, ...])"#,
    arguments: r#"- `x` — A variable number of parameters. [`Tuple(T)`](/reference/data-types/tuple) or [`Array(T)`](/reference/data-types/array) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)"#,
    parameters: r#"- `HLL_precision` — Optional. The base-2 logarithm of the number of cells in HyperLogLog. The default value is 17, which is effectively 96 KiB of space (2^17 cells, 6 bits each). Range: [12, 20]. [`UInt8`](/reference/data-types/int-uint)"#,
    returned_value: r#"Returns a UInt64-type number representing the approximate number of different argument values. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Basic usage**

```sql title=Query
SELECT uniqCombined(number) FROM numbers(1e6);
```

```response title=Response
┌─uniqCombined(number)─┐
│              1001148 │
└──────────────────────┘
```

**With custom precision**

```sql title=Query
SELECT uniqCombined(15)(number) FROM numbers(1e5);
```

```response title=Response
┌─uniqCombined(15)(number)─┐
│                   100768 │
└──────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_UNIQCOMBINED64_19BFD709: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the approximate number of different argument values.
It is the same as [`uniqCombined`](/reference/functions/aggregate-functions/uniqCombined), but uses a 64-bit hash for all data types rather than just for the String data type.

This function provides the result deterministically (it does not depend on the query processing order).

:::note
Since it uses 64-bit hash for all types, the result does not suffer from very high error for cardinalities significantly larger than `UINT_MAX` like [`uniqCombined`](/reference/functions/aggregate-functions/uniqCombined) does, which uses a 32-bit hash for non-String types.
:::

Compared to the [uniq](/reference/functions/aggregate-functions/uniq) function, the uniqCombined64 function:
- Consumes several times less memory
- Calculates with several times higher accuracy

<details>
<summary>Implementation details</summary>
This function calculates a 64-bit hash for all data types for all parameters in the aggregate, then uses it in calculations.
It uses a combination of three algorithms: array, hash table, and [HyperLogLog](https://en.wikipedia.org/wiki/HyperLogLog) with an error correction table:
- For a small number of distinct elements, an array is used
- When the set size is larger, a hash table is used
- For a larger number of elements, HyperLogLog is used, which will occupy a fixed amount of memory
</details>
"#,
    syntax: r#"uniqCombined64(HLL_precision)(x[, ...])
uniqCombined64(x[, ...])"#,
    arguments: r#"- `x` — A variable number of parameters. [`Tuple(T)`](/reference/data-types/tuple) or [`Array(T)`](/reference/data-types/array) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)"#,
    parameters: r#"- `HLL_precision` — Optional. The base-2 logarithm of the number of cells in HyperLogLog. The default value is 17, which is effectively 96 KiB of space (2^17 cells, 6 bits each). Range: [12, 20]. [`UInt8`](/reference/data-types/int-uint)"#,
    returned_value: r#"Returns a UInt64-type number representing the approximate number of different argument values. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Large dataset example**

```sql title=Query
SELECT uniqCombined64(number) FROM numbers(1e10);
```

```response title=Response
┌─uniqCombined64(number)─┐
│             9998568925 │
└────────────────────────┘
```

**Comparison with uniqCombined**

```sql title=Query
-- uniqCombined64 with large dataset
SELECT uniqCombined64(number) FROM numbers(1e10);

-- uniqCombined with same dataset shows poor approximation
SELECT uniqCombined(number) FROM numbers(1e10);
```

```response title=Response
┌─uniqCombined64(number)─┐
│             9998568925 │
└────────────────────────┘
approximately 10.00 billion
┌─uniqCombined(number)─┐
│           5545308725 │
└──────────────────────┘
approximately 5.55 billion
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_UNIQEXACT_B1F624D0: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the exact number of different argument values.

:::warning
The `uniqExact` function uses more memory than `uniq`, because the size of the state has unbounded growth as the number of different values increases.
Use the `uniqExact` function if you absolutely need an exact result.
Otherwise use the [`uniq`](/reference/functions/aggregate-functions/uniq) function.
:::
"#,
    syntax: r#"uniqExact(x[, ...])"#,
    arguments: r#"- `x` — The function takes a variable number of parameters. [`Tuple(T)`](/reference/data-types/tuple) or [`Array(T)`](/reference/data-types/array) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the exact number of different argument values as a UInt64. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Basic usage**

```sql title=Query
CREATE TABLE example_data
(
    id UInt32,
    category String
)
ENGINE = MemoryStore;

INSERT INTO example_data VALUES
(1, 'A'), (2, 'B'), (3, 'A'), (4, 'C'), (5, 'B'), (6, 'A');

SELECT uniqExact(category) as exact_unique_categories
FROM example_data;
```

```response title=Response
┌─exact_unique_categories─┐
│                       3 │
└─────────────────────────┘
```

**Multiple arguments**

```sql title=Query
SELECT uniqExact(id, category) as exact_unique_combinations
FROM example_data;
```

```response title=Response
┌─exact_unique_combinations─┐
│                         6 │
└───────────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_UNIQHLL12_6442017D: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the approximate number of different argument values, using the [HyperLogLog](https://en.wikipedia.org/wiki/HyperLogLog) algorithm.

:::warning
We do not recommend using this function. In most cases, use the [uniq](/reference/functions/aggregate-functions/uniq) or [uniqCombined](/reference/functions/aggregate-functions/uniqCombined) function.
:::

<details>
<summary>Implementation details</summary>
This function calculates a hash for all parameters in the aggregate, then uses it in calculations.
It uses the HyperLogLog algorithm to approximate the number of different argument values.

2^12 5-bit cells are used.
The size of the state is slightly more than 2.5 KB.
The result is not very accurate (up to ~10% error) for small data sets (\<10K elements).
However, the result is fairly accurate for high-cardinality data sets (10K-100M), with a maximum error of ~1.6%.
Starting from 100M, the estimation error increases, and the function will return very inaccurate results for data sets with extremely high cardinality (1B+ elements).

Provides a determinate result (it does not depend on the query processing order).
</details>
"#,
    syntax: r#"uniqHLL12(x[, ...])"#,
    arguments: r#"- `x` — The function takes a variable number of parameters. [`Tuple(T)`](/reference/data-types/tuple) or [`Array(T)`](/reference/data-types/array) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns a UInt64-type number representing the approximate number of different argument values. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Basic usage**

```sql title=Query
CREATE TABLE example_hll
(
    id UInt32,
    category String
)
ENGINE = MemoryStore;

INSERT INTO example_hll VALUES
(1, 'A'), (2, 'B'), (3, 'A'), (4, 'C'), (5, 'B'), (6, 'A');

SELECT uniqHLL12(category) AS hll_unique_categories
FROM example_hll;
```

```response title=Response
┌─hll_unique_categories─┐
│                     3 │
└───────────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_UNIQTHETA_962601CC: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the approximate number of different argument values, using the [Theta Sketch Framework](https://datasketches.apache.org/docs/Theta/ThetaSketches.html#theta-sketch-framework).

<details>
<summary>Implementation details</summary>

This function calculates a hash for all parameters in the aggregate, then uses it in calculations.
It uses the [KMV](https://datasketches.apache.org/docs/Theta/InverseEstimate.html) algorithm to approximate the number of different argument values.

4096(2^12) 64-bit sketch are used.
The size of the state is about 41 KB.

The relative error is 3.125% (95% confidence), see the [relative error table](https://datasketches.apache.org/docs/Theta/ThetaErrorTable.html) for detail.
</details>
"#,
    syntax: r#"uniqTheta(x[, ...])"#,
    arguments: r#"- `x` — The function takes a variable number of parameters. [`Tuple(T)`](/reference/data-types/tuple) or [`Array(T)`](/reference/data-types/array) or [`Date`](/reference/data-types/date) or [`DateTime`](/reference/data-types/datetime) or [`String`](/reference/data-types/string) or [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns a UInt64-type number representing the approximate number of different argument values. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Basic usage**

```sql title=Query
CREATE TABLE example_theta
(
    id UInt32,
    category String
)
ENGINE = MemoryStore;

INSERT INTO example_theta VALUES
(1, 'A'), (2, 'B'), (3, 'A'), (4, 'C'), (5, 'B'), (6, 'A');

SELECT uniqTheta(category) as theta_unique_categories
FROM example_theta;
```

```response title=Response
┌─theta_unique_categories─┐
│                       3 │
└─────────────────────────┘
```
"#,
    introduced_in: r#"21.6.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_UNIQUPTO_15ED50A9: FunctionDocumentation = FunctionDocumentation {
    description: r#"Calculates the number of distinct values of the argument, but only up to the specified threshold; if the number of distinct values exceeds the threshold, it returns 0."#,
    syntax: r#""#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_UPPER_0122B4C2: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts the ASCII Latin symbols in a string to uppercase."#,
    syntax: r#"upper(s)"#,
    arguments: r#"- `s` — The string to convert to uppercase. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns an uppercase string from `s`. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT upper('datastream');
```

```text
DATASTREAM
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_UPPERUTF8_75A618ED: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Converts a string to uppercase, assuming that the string contains valid UTF-8 encoded text.
If this assumption is violated, no exception is thrown and the result is undefined.

:::note
This function doesn't detect the language, e.g. for Turkish the result might not be exactly correct (i/İ vs. i/I).
If the length of the UTF-8 byte sequence is different for upper and lower case of a code point (such as `ẞ` and `ß`), the result may be incorrect for that code point.
:::"#,
    syntax: r#"upper_utf8(s)"#,
    arguments: r#"- `s` — A string type. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"A String data type value. [`String`](/reference/data-types/string)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT upper_utf8('München') AS Upperutf8
```

```response title=Response
┌─Upperutf8─┐
│ MÜNCHEN   │
└───────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_VARIANTELEMENT_1D151468: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Extracts a column with specified type from a `Variant` column."#,
    syntax: r#"variant_element(variant, type_name[, default_value])"#,
    arguments: r#"- `variant` — Variant column. [`Variant`](/reference/data-types/variant)
- `type_name` — The name of the variant type to extract. [`String`](/reference/data-types/string)
- `default_value` — The default value that will be used if variant doesn't have variant with specified type. Can be any type. Optional. [`Any`](/reference/data-types)"#,
    parameters: r#""#,
    returned_value: r#"Returns a column with the specified variant type extracted from the Variant column. [`Any`](/reference/data-types)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE test (v Variant(UInt64, String, Array(UInt64))) ENGINE = MemoryStore;
INSERT INTO test VALUES (NULL), (42), ('Hello, World!'), ([1, 2, 3]);
SELECT v, variant_element(v, 'String'), variant_element(v, 'UInt64'), variant_element(v, 'Array(UInt64)') FROM test;
```

```response title=Response
┌─v─────────────┬─variant_element(v, 'String')─┬─variant_element(v, 'UInt64')─┬─variant_element(v, 'Array(UInt64)')─┐
│ ᴺᵁᴸᴸ          │ ᴺᵁᴸᴸ                        │                        ᴺᵁᴸᴸ │ []                                 │
│ 42            │ ᴺᵁᴸᴸ                        │                          42 │ []                                 │
│ Hello, World! │ Hello, World!               │                        ᴺᵁᴸᴸ │ []                                 │
│ [1,2,3]       │ ᴺᵁᴸᴸ                        │                        ᴺᵁᴸᴸ │ [1,2,3]                            │
└───────────────┴─────────────────────────────┴─────────────────────────────┴────────────────────────────────────┘
```
"#,
    introduced_in: r#"25.2.0"#,
    categories: r#"Other"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_VARIANTTYPE_5DCD035B: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Returns the variant type name for each row of `Variant` column. If row contains NULL, it returns 'None' for it."#,
    syntax: r#"variant_type(variant)"#,
    arguments: r#"- `variant` — Variant column. [`Variant`](/reference/data-types/variant)"#,
    parameters: r#""#,
    returned_value: r#"Returns an Enum column with variant type name for each row. [`Enum`](/reference/data-types/enum)"#,
    examples: r#"**Usage example**

```sql title=Query
CREATE TABLE test (v Variant(UInt64, String, Array(UInt64))) ENGINE = MemoryStore;
INSERT INTO test VALUES (NULL), (42), ('Hello, World!'), ([1, 2, 3]);
SELECT variant_type(v) FROM test;
```

```response title=Response
┌─variant_type(v)─┐
│ None           │
│ UInt64         │
│ String         │
│ Array(UInt64)  │
└────────────────┘
```
"#,
    introduced_in: r#"24.2.0"#,
    categories: r#"Other"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_VARPOP_E5527727: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates the population variance.

The population variance is calculated using the formula:

$$
\frac{\Sigma{(x - \bar{x})^2}}{n}
$$

<br/>

Where:
- $x$ is each value in the population
- $\bar{x}$ is the population mean
- $n$ is the population size

:::note
This function uses a numerically unstable algorithm. If you need [numerical stability](https://en.wikipedia.org/wiki/Numerical_stability) in calculations, use the [`varPopStable`](/reference/functions/aggregate-functions/varPopStable) function. It works slower but provides a lower computational error.
:::
"#,
    syntax: r#"varPop(x)"#,
    arguments: r#"- `x` — Population of values to find the population variance of. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the population variance of `x`. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Computing population variance**

```sql title=Query
DROP TABLE IF EXISTS test_data;
CREATE TABLE test_data
(
    x UInt8,
)
ENGINE = MemoryStore;

INSERT INTO test_data VALUES (3), (3), (3), (4), (4), (5), (5), (7), (11), (15);

SELECT
    varPop(x) AS var_pop
FROM test_data;
```

```response title=Response
┌─var_pop─┐
│    14.4 │
└─────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_VARSAMP_66ABE149: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculate the sample variance of a data set.

The sample variance is calculated using the formula:

$$
\frac{\Sigma{(x - \bar{x})^2}}{n-1}
$$

<br/>

Where:
- $x$ is each individual data point in the data set
- $\bar{x}$ is the arithmetic mean of the data set
- $n$ is the number of data points in the data set

The function assumes that the input data set represents a sample from a larger population. If you want to calculate the variance of the entire population (when you have the complete data set), you should use [`varPop`](/reference/functions/aggregate-functions/varPop) instead.

:::note
This function uses a numerically unstable algorithm. If you need [numerical stability](https://en.wikipedia.org/wiki/Numerical_stability) in calculations, use the [`varSampStable`](/reference/functions/aggregate-functions/varSampStable) function. It works slower but provides a lower computational error.
:::
"#,
    syntax: r#"varSamp(x)"#,
    arguments: r#"- `x` — The population for which you want to calculate the sample variance. [`(U)Int*`](/reference/data-types/int-uint) or [`Float*`](/reference/data-types/float) or [`Decimal*`](/reference/data-types/decimal)"#,
    parameters: r#""#,
    returned_value: r#"Returns the sample variance of the input data set `x`. [`Float64`](/reference/data-types/float)"#,
    examples: r#"**Computing sample variance**

```sql title=Query
DROP TABLE IF EXISTS test_data;
CREATE TABLE test_data
(
    x Float64
)
ENGINE = MemoryStore;

INSERT INTO test_data VALUES (10.5), (12.3), (9.8), (11.2), (10.7);

SELECT round(varSamp(x),3) AS var_samp FROM test_data;
```

```response title=Response
┌─var_samp─┐
│    0.865 │
└──────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_XXHASH64_7BBAACD9: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Calculates a [xxHash](http://cyan4973.github.io/xxHash/) from a string.

For the 32-bit version see [`xxHash32`](#xxHash32)"#,
    syntax: r#"xxhash64(arg)"#,
    arguments: r#"- `arg` — Input string to hash. [`String`](/reference/data-types/string)"#,
    parameters: r#""#,
    returned_value: r#"Returns the computed 64-bit hash of the input string. [`UInt64`](/reference/data-types/int-uint)"#,
    examples: r#"**Usage example**

```sql title=Query
SELECT xxhash64('Hello, world!');
```

```response title=Response
┌─xxhash64('Hello, world!')─┐
│      17691043854468224118 │
└───────────────────────────┘
```
"#,
    introduced_in: r#"20.1.0"#,
    categories: r#"Hash"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_YESTERDAY_EAC9E8DD: FunctionDocumentation = FunctionDocumentation {
    description: r#"
Accepts zero arguments and returns yesterday's date at one of the moments of query analysis.
"#,
    syntax: r#"yesterday()"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"Returns yesterday's date. [`Date`](/reference/data-types/date)"#,
    examples: r#"**Get yesterday's date**

```sql title=Query
SELECT yesterday();
SELECT today() - 1;
```

```response title=Response
┌─yesterday()─┐
│  2025-06-09 │
└─────────────┘
┌─minus(today(), 1)─┐
│        2025-06-09 │
└───────────────────┘
```
"#,
    introduced_in: r#"1.1.0"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_L2DISTANCE_VECTOR: FunctionDocumentation = FunctionDocumentation {
    description: r#"Calculates the Euclidean distance between two numeric vectors."#,
    syntax: r#"l2_distance(vector1, vector2)"#,
    arguments: r#"- `vector1` — First vector. `Array(T)` or `Tuple(T)`.
- `vector2` — Second vector with the same number of elements. `Array(T)` or `Tuple(T)`."#,
    parameters: r#""#,
    returned_value: r#"The Euclidean distance. `Float32` when the common array element type is `Float16`, `Float32`, or `BFloat16`, otherwise `Float64`."#,
    examples: r#"```sql
SELECT l2_distance([1, 2], [4, 6])
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Vector"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_COSINEDISTANCE_VECTOR: FunctionDocumentation = FunctionDocumentation {
    description: r#"Calculates one minus the cosine similarity of two numeric vectors. Smaller values mean greater similarity."#,
    syntax: r#"cosine_distance(vector1, vector2)"#,
    arguments: r#"- `vector1` — First vector. `Array(T)` or `Tuple(T)`.
- `vector2` — Second vector with the same number of elements. `Array(T)` or `Tuple(T)`."#,
    parameters: r#""#,
    returned_value: r#"The cosine distance. `Float32` when the common array element type is `Float16`, `Float32`, or `BFloat16`, otherwise `Float64`."#,
    examples: r#"```sql
SELECT cosine_distance([1, 0], [0, 1])
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Vector"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_DOTPRODUCT_VECTOR: FunctionDocumentation = FunctionDocumentation {
    description: r#"Calculates the sum of products of corresponding vector elements. Greater values mean greater similarity when used for nearest-neighbor search."#,
    syntax: r#"dot_product(vector1, vector2)"#,
    arguments: r#"- `vector1` — First vector. `Array(T)` or `Tuple(T)`.
- `vector2` — Second vector with the same number of elements. `Array(T)` or `Tuple(T)`."#,
    parameters: r#""#,
    returned_value: r#"The dot product. Its numeric type follows the element-wise multiplication and addition result types."#,
    examples: r#"```sql
SELECT dot_product((1, 2), (3, 4))
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Vector"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_L2DISTANCETRANSPOSED_VECTOR: FunctionDocumentation = FunctionDocumentation {
    description: r#"Calculates Euclidean distance from selected leading QBit planes. Lower precision reduces I/O at the cost of accuracy."#,
    syntax: r#"l2_distance_transposed(vector, reference, precision[, used_dims])"#,
    arguments: r#"- `vector` — Stored vector. `QBit(T, N[, stride])`.
- `reference` — Numeric reference array with at least `used_dims` elements.
- `precision` — Constant number of leading bits per coordinate, from 1 to the element width.
- `used_dims` — Optional constant number of leading dimensions; it must be a multiple of the QBit stride."#,
    parameters: r#""#,
    returned_value: r#"The approximate Euclidean distance. `Float64`."#,
    examples: r#"```sql
SELECT l2_distance_transposed(vec, [0.1, 0.2, 0.3], 16)
FROM embeddings
ORDER BY 1
LIMIT 10
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Vector"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_COSINEDISTANCETRANSPOSED_VECTOR: FunctionDocumentation = FunctionDocumentation {
    description: r#"Calculates cosine distance from selected leading QBit planes. Lower precision reduces I/O at the cost of accuracy."#,
    syntax: r#"cosine_distance_transposed(vector, reference, precision[, used_dims])"#,
    arguments: r#"- `vector` — Stored vector. `QBit(T, N[, stride])`.
- `reference` — Numeric reference array with at least `used_dims` elements.
- `precision` — Constant number of leading bits per coordinate, from 1 to the element width.
- `used_dims` — Optional constant number of leading dimensions; it must be a multiple of the QBit stride."#,
    parameters: r#""#,
    returned_value: r#"The approximate cosine distance. `Float64`."#,
    examples: r#"```sql
SELECT cosine_distance_transposed(vec, [0.1, 0.2, 0.3], 16)
FROM embeddings
ORDER BY 1
LIMIT 10
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Vector"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_DOTPRODUCTTRANSPOSED_VECTOR: FunctionDocumentation = FunctionDocumentation {
    description: r#"Calculates dot product from selected leading QBit planes. Sort by it in descending order for nearest-neighbor search."#,
    syntax: r#"dot_product_transposed(vector, reference, precision[, used_dims])"#,
    arguments: r#"- `vector` — Stored vector. `QBit(T, N[, stride])`.
- `reference` — Numeric reference array with at least `used_dims` elements.
- `precision` — Constant number of leading bits per coordinate, from 1 to the element width.
- `used_dims` — Optional constant number of leading dimensions; it must be a multiple of the QBit stride."#,
    parameters: r#""#,
    returned_value: r#"The approximate dot product. `Float64`."#,
    examples: r#"```sql
SELECT dot_product_transposed(vec, [0.1, 0.2, 0.3], 16)
FROM embeddings
ORDER BY 1 DESC
LIMIT 10
```"#,
    introduced_in: r#"0.1.0"#,
    categories: r#"Vector"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_CONCAT_WS_CB2F566D: FunctionDocumentation = FunctionDocumentation {
    description: r#"Joins strings using the supplied separator."#,
    syntax: r#"concat_with_separator(separator[, value, ...])"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_EXTRACTALLGROUPS_7954B078: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the captured groups for each match of the regular expression."#,
    syntax: r#"regex_extract_all_groups(text, pattern)"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Regular Expressions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_INSTR_E1403D6E: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the one-based byte position of the first match, ignoring ASCII case, or zero when absent."#,
    syntax: r#"instr(text, needle)"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LTRIM_FB85FB78: FunctionDocumentation = FunctionDocumentation {
    description: r#"Removes matching characters from the beginning of a string."#,
    syntax: r#"trim_left(text[, characters])"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MOD_AD148A3C: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the remainder of division."#,
    syntax: r#"mod(dividend, divisor)"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"Arithmetic"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_REPLACE_9DDE3601: FunctionDocumentation = FunctionDocumentation {
    description: r#"Replaces every occurrence of a substring."#,
    syntax: r#"replace_all(text, needle, replacement)"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_RTRIM_65A28B9C: FunctionDocumentation = FunctionDocumentation {
    description: r#"Removes matching characters from the end of a string."#,
    syntax: r#"trim_right(text[, characters])"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TRIM_9E2CD3A4: FunctionDocumentation = FunctionDocumentation {
    description: r#"Removes matching characters from both ends of a string."#,
    syntax: r#"trim(text[, characters])"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#""#,
    examples: r#""#,
    introduced_in: r#""#,
    categories: r#"String"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_GROUPING: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a UInt64 bitmask indicating which GROUP BY expressions are aggregated (1) versus grouped (0) in the current row of a GROUPING SETS, ROLLUP, CUBE, or WITH TOTALS query."#,
    syntax: r#"grouping(expr1[, expr2, ...])"#,
    arguments: r#"- `expr1, ...` — One to 64 expressions that appear in the GROUP BY clause."#,
    parameters: r#""#,
    returned_value: r#"A `UInt64` bitmask with bit `0` for grouped expressions and `1` for rolled-up expressions (most-significant bit corresponds to the first argument)."#,
    examples: r#"SELECT a, b, grouping(a, b) AS gid, count() FROM t GROUP BY ROLLUP(a, b);"#,
    introduced_in: r#""#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_PERCENTILE_CONT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes a continuous interpolated percentile over a group ordered by WITHIN GROUP (ORDER BY expr)."#,
    syntax: r#"percentile_cont(fraction) WITHIN GROUP (ORDER BY expr [ASC | DESC])"#,
    arguments: r#"- `fraction` — Constant number in `[0, 1]`."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` interpolated value, or `NULL` when the group has no non-NULL rows."#,
    examples: r#"SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY score) FROM t;"#,
    introduced_in: r#""#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_PERCENTILE_DISC: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes a discrete percentile over a group ordered by WITHIN GROUP (ORDER BY expr)."#,
    syntax: r#"percentile_disc(fraction) WITHIN GROUP (ORDER BY expr [ASC | DESC])"#,
    arguments: r#"- `fraction` — Constant number in `[0, 1]`."#,
    parameters: r#""#,
    returned_value: r#"The first ordered value whose cumulative distribution is at least `fraction`, or `NULL` when empty."#,
    examples: r#"SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY name) FROM t;"#,
    introduced_in: r#""#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_MODE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the most frequent non-NULL value in a group ordered by WITHIN GROUP (ORDER BY expr), breaking ties by the first value in the requested order."#,
    syntax: r#"mode() WITHIN GROUP (ORDER BY expr [ASC | DESC])"#,
    arguments: r#""#,
    parameters: r#""#,
    returned_value: r#"The modal value as `Nullable(T)`, or `NULL` when the group has no non-NULL rows."#,
    examples: r#"SELECT mode() WITHIN GROUP (ORDER BY category ASC) FROM t;"#,
    introduced_in: r#""#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TIME_BUCKET: FunctionDocumentation = FunctionDocumentation {
    description: r#"Aligns a date, timestamp, or integer value down to the start of its fixed or calendar-aligned time bucket, with optional origin offset and time zone."#,
    syntax: r#"time_bucket(interval, ts [, origin] [, timezone])"#,
    arguments: r#"- `interval` — Bucket width as an `INTERVAL` expression or interval string (e.g. `INTERVAL 5 MINUTE` or `'5 minutes'`).
- `ts` — Input `Date`, `Date32`, `DateTime`, `DateTime64`, or integer value.
- `origin` — Optional alignment anchor timestamp/integer (may lie before or after `ts`).
- `timezone` — Optional constant IANA time zone name."#,
    parameters: r#""#,
    returned_value: r#"Bucket start timestamp/date/integer preserving the precision of `ts`."#,
    examples: r#"SELECT time_bucket(INTERVAL 15 MINUTE, to_datetime('2024-06-01 10:22:00'));"#,
    introduced_in: r#"0.3.8"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TUMBLE_START: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the inclusive start timestamp of the non-overlapping tumbling window of width `interval` containing `ts`."#,
    syntax: r#"tumble_start(ts, interval [, timezone])"#,
    arguments: r#"- `ts` — Input `Date`, `Date32`, `DateTime`, or `DateTime64`.
- `interval` — Positive `INTERVAL` defining the tumbling window width.
- `timezone` — Optional constant IANA time zone name."#,
    parameters: r#""#,
    returned_value: r#"Inclusive window start timestamp/date."#,
    examples: r#"SELECT tumble_start(to_datetime('2024-06-01 10:22:00'), INTERVAL 10 MINUTE);"#,
    introduced_in: r#"0.3.8"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TUMBLE_END: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the exclusive end timestamp (`tumble_start + interval`) of the non-overlapping tumbling window of width `interval` containing `ts`."#,
    syntax: r#"tumble_end(ts, interval [, timezone])"#,
    arguments: r#"- `ts` — Input `Date`, `Date32`, `DateTime`, or `DateTime64`.
- `interval` — Positive `INTERVAL` defining the tumbling window width.
- `timezone` — Optional constant IANA time zone name."#,
    parameters: r#""#,
    returned_value: r#"Exclusive window end timestamp/date."#,
    examples: r#"SELECT tumble_end(to_datetime('2024-06-01 10:22:00'), INTERVAL 10 MINUTE);"#,
    introduced_in: r#"0.3.8"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_HOP_START: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the inclusive start timestamp of the earliest hopping (sliding) window of width `window_interval` advancing by `hop_interval` that contains `ts`."#,
    syntax: r#"hop_start(ts, hop_interval, window_interval [, timezone])"#,
    arguments: r#"- `ts` — Input `Date`, `Date32`, `DateTime`, or `DateTime64`.
- `hop_interval` — Positive `INTERVAL` defining the hop (slide) step.
- `window_interval` — Positive `INTERVAL` defining the window size (must be >= `hop_interval`).
- `timezone` — Optional constant IANA time zone name."#,
    parameters: r#""#,
    returned_value: r#"Inclusive start timestamp/date of the earliest matching hopping window."#,
    examples: r#"SELECT hop_start(to_datetime('2024-06-01 10:12:00'), INTERVAL 5 MINUTE, INTERVAL 10 MINUTE);"#,
    introduced_in: r#"0.3.8"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_HOP_END: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the exclusive end timestamp of the earliest hopping (sliding) window of width `window_interval` advancing by `hop_interval` that contains `ts`."#,
    syntax: r#"hop_end(ts, hop_interval, window_interval [, timezone])"#,
    arguments: r#"- `ts` — Input `Date`, `Date32`, `DateTime`, or `DateTime64`.
- `hop_interval` — Positive `INTERVAL` defining the hop (slide) step.
- `window_interval` — Positive `INTERVAL` defining the window size (must be >= `hop_interval`).
- `timezone` — Optional constant IANA time zone name."#,
    parameters: r#""#,
    returned_value: r#"Exclusive end timestamp/date of the earliest matching hopping window."#,
    examples: r#"SELECT hop_end(to_datetime('2024-06-01 10:12:00'), INTERVAL 5 MINUTE, INTERVAL 10 MINUTE);"#,
    introduced_in: r#"0.3.8"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_RETENTION: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes cohort retention over a group: returns an `Array(UInt8)` where element 1 is 1 if condition `c1` held for at least one row, and each subsequent element `i` is 1 if both `c1` and `ci` held."#,
    syntax: r#"retention(c1, c2, ...)"#,
    arguments: r#"- `c1, c2, ...` — 1 to 32 boolean or integer condition expressions (`NULL` counts as false)."#,
    parameters: r#""#,
    returned_value: r#"`Array(UInt8)` of length equal to the number of conditions."#,
    examples: r#"SELECT user_id, retention(day = 0, day = 1, day = 7) FROM events GROUP BY user_id;"#,
    introduced_in: r#"0.3.8"#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_WINDOW_FUNNEL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Searches a timestamp-ordered event stream for the longest sequential chain of conditions `c1, c2, ...` completed within `window` units of the first step."#,
    syntax: r#"window_funnel(window[, mode...])(ts, c1, c2, ...)"#,
    arguments: r#"- `ts` — Event timestamp (`Date`, `Date32`, `DateTime`, `DateTime64`, or integer).
- `c1, c2, ...` — 1 to 32 boolean or integer funnel step conditions."#,
    parameters: r#"- `window` — Non-negative sliding window length in native units of `ts`.
- `mode` — Optional mode strings: `'strict_deduplication'`, `'strict_order'`, `'strict_increase'`, `'strict_once'`."#,
    returned_value: r#"`UInt32` maximum consecutive funnel step reached (`0..=N`)."#,
    examples: r#"SELECT user_id, window_funnel(3600)(ts, ev = 'view', ev = 'cart', ev = 'buy') FROM events GROUP BY user_id;"#,
    introduced_in: r#"0.3.8"#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SEQUENCE_MATCH: FunctionDocumentation = FunctionDocumentation {
    description: r#"Checks whether a timestamp-ordered event stream contains a sequence of events matching a regex-like event pattern (`(?N)`, `.`, `.*`, `(?t op seconds)`)."#,
    syntax: r#"sequence_match(pattern)(ts, c1, c2, ...)"#,
    arguments: r#"- `ts` — Event timestamp (`Date`, `Date32`, `DateTime`, `DateTime64`, or integer).
- `c1, c2, ...` — 1 to 32 boolean or integer event conditions referenced as `(?1)`..`(?N)`."#,
    parameters: r#"- `pattern` — Pattern string combining `(?N)`, `.`, `.*`, and time-delta constraints `(?t==|!=|<|<=|>|>=X)`."#,
    returned_value: r#"`UInt8` (`1` if the pattern matched, `0` otherwise)."#,
    examples: r#"SELECT user_id, sequence_match('(?1)(?t>=10).*(?2)')(ts, ev = 'A', ev = 'B') FROM events GROUP BY user_id;"#,
    introduced_in: r#"0.3.8"#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SEQUENCE_COUNT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Counts the maximum number of non-overlapping occurrences of an event pattern (`(?N)`, `.`, `.*`, `(?t op seconds)`) in a timestamp-ordered event stream."#,
    syntax: r#"sequence_count(pattern)(ts, c1, c2, ...)"#,
    arguments: r#"- `ts` — Event timestamp (`Date`, `Date32`, `DateTime`, `DateTime64`, or integer).
- `c1, c2, ...` — 1 to 32 boolean or integer event conditions referenced as `(?1)`..`(?N)`."#,
    parameters: r#"- `pattern` — Pattern string combining `(?N)`, `.`, `.*`, and time-delta constraints `(?t==|!=|<|<=|>|>=X)`."#,
    returned_value: r#"`UInt64` count of non-overlapping pattern matches."#,
    examples: r#"SELECT user_id, sequence_count('(?1).*(?2)')(ts, ev = 'open', ev = 'close') FROM events GROUP BY user_id;"#,
    introduced_in: r#"0.3.8"#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SEQUENCE_NEXT_NODE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Finds a chain of consecutive events matching `c1, c2, ...` in `direction` (`'forward'` or `'backward'`) anchored by `base` (`'head'`, `'tail'`, `'first_match'`, or `'last_match'`) and returns the next `event` value."#,
    syntax: r#"sequence_next_node(direction, base)(ts, event[, c1, c2, ...])"#,
    arguments: r#"- `ts` — Event timestamp (`Date`, `Date32`, `DateTime`, `DateTime64`, or integer).
- `event` — Event value column whose next value is returned.
- `c1, c2, ...` — 0 to 32 boolean or integer conditions defining the prefix chain."#,
    parameters: r#"- `direction` — `'forward'` (chronological) or `'backward'` (reverse chronological).
- `base` — `'head'` (forward only), `'tail'` (backward only), `'first_match'`, or `'last_match'`."#,
    returned_value: r#"`Nullable(T)` next event value, or `NULL` if no match or no subsequent event exists."#,
    examples: r#"SELECT user_id, sequence_next_node('forward', 'head')(ts, page, page = 'home', page = 'cart') FROM clicks GROUP BY user_id;"#,
    introduced_in: r#"0.3.8"#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_EMPTY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Creates an empty 64-bit Roaring `Bitmap`."#,
    syntax: r#"bitmap_empty()"#,
    arguments: r#"None."#,
    parameters: r#""#,
    returned_value: r#"An empty `Bitmap`."#,
    examples: r#"SELECT bitmap_cardinality(bitmap_empty());"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_BUILD: FunctionDocumentation = FunctionDocumentation {
    description: r#"Builds a 64-bit Roaring `Bitmap` from an array of non-negative 8..64-bit integers."#,
    syntax: r#"bitmap_build(arr)"#,
    arguments: r#"- `arr` — `Array` of 8..64-bit integers (`NULL` elements are ignored; negative values fail)."#,
    parameters: r#""#,
    returned_value: r#"A `Bitmap` containing the distinct elements of `arr`."#,
    examples: r#"SELECT bitmap_to_array(bitmap_build([3, 1, 3, 2]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_FROM_RANGE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Creates a `Bitmap` containing all integers in the half-open interval `[start, end)`."#,
    syntax: r#"bitmap_from_range(start, end)"#,
    arguments: r#"- `start` — Inclusive lower bound (non-negative integer).
- `end` — Exclusive upper bound (non-negative integer)."#,
    parameters: r#""#,
    returned_value: r#"A `Bitmap` containing `[start, end)`, or empty if `start >= end`."#,
    examples: r#"SELECT bitmap_cardinality(bitmap_from_range(10, 20));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_TO_ARRAY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Materializes the sorted elements of a `Bitmap` as `Array(UInt64)`."#,
    syntax: r#"bitmap_to_array(b)"#,
    arguments: r#"- `b` — `Bitmap` value."#,
    parameters: r#""#,
    returned_value: r#"Sorted `Array(UInt64)` of all elements in `b`."#,
    examples: r#"SELECT bitmap_to_array(bitmap_build([10, 2, 5]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_TO_STRING: FunctionDocumentation = FunctionDocumentation {
    description: r#"Formats the sorted elements of a `Bitmap` as a comma-separated string (`'1,2,3'`)."#,
    syntax: r#"bitmap_to_string(b)"#,
    arguments: r#"- `b` — `Bitmap` value."#,
    parameters: r#""#,
    returned_value: r#"`String` listing elements in ascending order."#,
    examples: r#"SELECT bitmap_to_string(bitmap_build([3, 1, 2]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_TO_BYTES: FunctionDocumentation = FunctionDocumentation {
    description: r#"Serializes a `Bitmap` into its portable 64-bit Roaring binary representation (empty bitmap = empty byte string)."#,
    syntax: r#"bitmap_to_bytes(b)"#,
    arguments: r#"- `b` — `Bitmap` value."#,
    parameters: r#""#,
    returned_value: r#"Raw portable 64-bit Roaring bytes as `String`."#,
    examples: r#"SELECT length(bitmap_to_bytes(bitmap_build([1, 2, 3])));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_FROM_BYTES: FunctionDocumentation = FunctionDocumentation {
    description: r#"Deserializes a `Bitmap` from its portable 64-bit Roaring binary representation."#,
    syntax: r#"bitmap_from_bytes(bytes)"#,
    arguments: r#"- `bytes` — `String` or `FixedString` holding portable 64-bit Roaring bytes."#,
    parameters: r#""#,
    returned_value: r#"Decoded `Bitmap`."#,
    examples: r#"SELECT bitmap_cardinality(bitmap_from_bytes(bitmap_to_bytes(bitmap_build([1, 2]))));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_AND: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the set intersection of two `Bitmap` values."#,
    syntax: r#"bitmap_and(a, b)"#,
    arguments: r#"- `a`, `b` — `Bitmap` values."#,
    parameters: r#""#,
    returned_value: r#"`Bitmap` containing elements present in both `a` and `b`."#,
    examples: r#"SELECT bitmap_to_array(bitmap_and(bitmap_build([1, 2, 3]), bitmap_build([2, 3, 4])));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_OR: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the set union of two `Bitmap` values."#,
    syntax: r#"bitmap_or(a, b)"#,
    arguments: r#"- `a`, `b` — `Bitmap` values."#,
    parameters: r#""#,
    returned_value: r#"`Bitmap` containing elements present in `a` or `b`."#,
    examples: r#"SELECT bitmap_to_array(bitmap_or(bitmap_build([1, 2]), bitmap_build([2, 3])));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_XOR: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the symmetric difference of two `Bitmap` values."#,
    syntax: r#"bitmap_xor(a, b)"#,
    arguments: r#"- `a`, `b` — `Bitmap` values."#,
    parameters: r#""#,
    returned_value: r#"`Bitmap` containing elements present in exactly one of `a` or `b`."#,
    examples: r#"SELECT bitmap_to_array(bitmap_xor(bitmap_build([1, 2]), bitmap_build([2, 3])));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_ANDNOT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the set difference `a \ b` of two `Bitmap` values."#,
    syntax: r#"bitmap_andnot(a, b)"#,
    arguments: r#"- `a`, `b` — `Bitmap` values."#,
    parameters: r#""#,
    returned_value: r#"`Bitmap` containing elements in `a` that are not in `b`."#,
    examples: r#"SELECT bitmap_to_array(bitmap_andnot(bitmap_build([1, 2, 3]), bitmap_build([2])));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_AND_CARDINALITY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the exact cardinality of the intersection of two `Bitmap` values without allocating an intermediate bitmap."#,
    syntax: r#"bitmap_and_cardinality(a, b)"#,
    arguments: r#"- `a`, `b` — `Bitmap` values."#,
    parameters: r#""#,
    returned_value: r#"`UInt64` count of elements in both `a` and `b`."#,
    examples: r#"SELECT bitmap_and_cardinality(bitmap_build([1, 2, 3]), bitmap_build([2, 3, 4]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_OR_CARDINALITY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the exact cardinality of the union of two `Bitmap` values without allocating an intermediate bitmap."#,
    syntax: r#"bitmap_or_cardinality(a, b)"#,
    arguments: r#"- `a`, `b` — `Bitmap` values."#,
    parameters: r#""#,
    returned_value: r#"`UInt64` count of distinct elements across `a` and `b`."#,
    examples: r#"SELECT bitmap_or_cardinality(bitmap_build([1, 2]), bitmap_build([2, 3]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_XOR_CARDINALITY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the exact cardinality of the symmetric difference of two `Bitmap` values without allocating an intermediate bitmap."#,
    syntax: r#"bitmap_xor_cardinality(a, b)"#,
    arguments: r#"- `a`, `b` — `Bitmap` values."#,
    parameters: r#""#,
    returned_value: r#"`UInt64` count of elements in exactly one of `a` or `b`."#,
    examples: r#"SELECT bitmap_xor_cardinality(bitmap_build([1, 2]), bitmap_build([2, 3]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_ANDNOT_CARDINALITY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the exact cardinality of the set difference `a \ b` without allocating an intermediate bitmap."#,
    syntax: r#"bitmap_andnot_cardinality(a, b)"#,
    arguments: r#"- `a`, `b` — `Bitmap` values."#,
    parameters: r#""#,
    returned_value: r#"`UInt64` count of elements in `a` not in `b`."#,
    examples: r#"SELECT bitmap_andnot_cardinality(bitmap_build([1, 2, 3]), bitmap_build([2]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_CARDINALITY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the number of distinct elements stored in a `Bitmap`."#,
    syntax: r#"bitmap_cardinality(b)"#,
    arguments: r#"- `b` — `Bitmap` value."#,
    parameters: r#""#,
    returned_value: r#"`UInt64` element count."#,
    examples: r#"SELECT bitmap_cardinality(bitmap_build([1, 2, 2, 3]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_IS_EMPTY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns `true` if the `Bitmap` contains no elements."#,
    syntax: r#"bitmap_is_empty(b)"#,
    arguments: r#"- `b` — `Bitmap` value."#,
    parameters: r#""#,
    returned_value: r#"`Bool` (`true` when empty, `false` otherwise)."#,
    examples: r#"SELECT bitmap_is_empty(bitmap_empty());"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_CONTAINS: FunctionDocumentation = FunctionDocumentation {
    description: r#"Checks whether a `Bitmap` contains the given integer element."#,
    syntax: r#"bitmap_contains(b, x)"#,
    arguments: r#"- `b` — `Bitmap` value.
- `x` — 8..64-bit integer to test (negative values always return `false`)."#,
    parameters: r#""#,
    returned_value: r#"`Bool`."#,
    examples: r#"SELECT bitmap_contains(bitmap_build([1, 5, 9]), 5);"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_HAS_ALL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Checks whether `a` is a superset of `b` (every element of `b` is present in `a`)."#,
    syntax: r#"bitmap_has_all(a, b)"#,
    arguments: r#"- `a`, `b` — `Bitmap` values."#,
    parameters: r#""#,
    returned_value: r#"`Bool`."#,
    examples: r#"SELECT bitmap_has_all(bitmap_build([1, 2, 3]), bitmap_build([1, 3]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_HAS_ANY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Checks whether two `Bitmap` values share at least one element."#,
    syntax: r#"bitmap_has_any(a, b)"#,
    arguments: r#"- `a`, `b` — `Bitmap` values."#,
    parameters: r#""#,
    returned_value: r#"`Bool`."#,
    examples: r#"SELECT bitmap_has_any(bitmap_build([1, 2]), bitmap_build([2, 3]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_MIN: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the smallest element in a `Bitmap`, or `NULL` if it is empty."#,
    syntax: r#"bitmap_min(b)"#,
    arguments: r#"- `b` — `Bitmap` value."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(UInt64)`."#,
    examples: r#"SELECT bitmap_min(bitmap_build([10, 3, 7]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_MAX: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the largest element in a `Bitmap`, or `NULL` if it is empty."#,
    syntax: r#"bitmap_max(b)"#,
    arguments: r#"- `b` — `Bitmap` value."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(UInt64)`."#,
    examples: r#"SELECT bitmap_max(bitmap_build([10, 3, 7]));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_RANK: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the number of elements in `b` that are less than or equal to `x`."#,
    syntax: r#"bitmap_rank(b, x)"#,
    arguments: r#"- `b` — `Bitmap` value.
- `x` — 8..64-bit integer threshold."#,
    parameters: r#""#,
    returned_value: r#"`UInt64` count of elements `<= x`."#,
    examples: r#"SELECT bitmap_rank(bitmap_build([1, 5, 10]), 5);"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_ADD: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a `Bitmap` with the non-negative integer `x` added."#,
    syntax: r#"bitmap_add(b, x)"#,
    arguments: r#"- `b` — `Bitmap` value.
- `x` — Non-negative 8..64-bit integer."#,
    parameters: r#""#,
    returned_value: r#"Updated `Bitmap`."#,
    examples: r#"SELECT bitmap_to_array(bitmap_add(bitmap_build([1, 2]), 5));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_REMOVE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a `Bitmap` with the integer `x` removed if present."#,
    syntax: r#"bitmap_remove(b, x)"#,
    arguments: r#"- `b` — `Bitmap` value.
- `x` — 8..64-bit integer."#,
    parameters: r#""#,
    returned_value: r#"Updated `Bitmap`."#,
    examples: r#"SELECT bitmap_to_array(bitmap_remove(bitmap_build([1, 2, 3]), 2));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_SUBSET_IN_RANGE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a `Bitmap` containing only the elements of `b` within the half-open interval `[start, end)`."#,
    syntax: r#"bitmap_subset_in_range(b, start, end)"#,
    arguments: r#"- `b` — `Bitmap` value.
- `start` — Inclusive lower bound.
- `end` — Exclusive upper bound."#,
    parameters: r#""#,
    returned_value: r#"Filtered `Bitmap`."#,
    examples: r#"SELECT bitmap_to_array(bitmap_subset_in_range(bitmap_build([1, 5, 10, 15]), 5, 15));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_SUBSET_LIMIT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a paginated slice of `b`: skips the first `offset` sorted elements and keeps at most `limit` elements."#,
    syntax: r#"bitmap_subset_limit(b, offset, limit)"#,
    arguments: r#"- `b` — `Bitmap` value.
- `offset` — Number of smallest elements to skip.
- `limit` — Maximum number of elements to keep."#,
    parameters: r#""#,
    returned_value: r#"Paginated `Bitmap`."#,
    examples: r#"SELECT bitmap_to_array(bitmap_subset_limit(bitmap_build([10, 20, 30, 40]), 1, 2));"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Bitmap"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_AGG: FunctionDocumentation = FunctionDocumentation {
    description: r#"Aggregates non-negative 8..64-bit integers in each group into a single 64-bit Roaring `Bitmap`."#,
    syntax: r#"bitmap_agg(x)"#,
    arguments: r#"- `x` — 8..64-bit integer expression (`NULL` values are skipped)."#,
    parameters: r#""#,
    returned_value: r#"`Bitmap` of all distinct values in the group."#,
    examples: r#"SELECT day, bitmap_cardinality(bitmap_agg(user_id)) FROM events GROUP BY day;"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_UNION_AGG: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the set union of all `Bitmap` values in a group (also callable via alias `bitmap_union` and supported in `SimpleAggregateFunction`)."#,
    syntax: r#"bitmap_union_agg(b)"#,
    arguments: r#"- `b` — `Bitmap` expression (`NULL` values are skipped)."#,
    parameters: r#""#,
    returned_value: r#"Combined `Bitmap`."#,
    examples: r#"SELECT bitmap_cardinality(bitmap_union_agg(users)) FROM daily_users;"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_UNION_COUNT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the exact distinct count across the union of all `Bitmap` values in a group."#,
    syntax: r#"bitmap_union_count(b)"#,
    arguments: r#"- `b` — `Bitmap` expression (`NULL` values are skipped)."#,
    parameters: r#""#,
    returned_value: r#"`UInt64` exact cardinality of the union."#,
    examples: r#"SELECT bitmap_union_count(users) AS total_dau FROM daily_users;"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_INTERSECT_AGG: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the set intersection of all non-NULL `Bitmap` values in a group."#,
    syntax: r#"bitmap_intersect_agg(b)"#,
    arguments: r#"- `b` — `Bitmap` expression (`NULL` values are skipped)."#,
    parameters: r#""#,
    returned_value: r#"`Bitmap` of elements common to every row in the group."#,
    examples: r#"SELECT bitmap_cardinality(bitmap_intersect_agg(users)) FROM daily_users;"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BITMAP_XOR_AGG: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the symmetric difference (XOR) across all non-NULL `Bitmap` values in a group."#,
    syntax: r#"bitmap_xor_agg(b)"#,
    arguments: r#"- `b` — `Bitmap` expression (`NULL` values are skipped)."#,
    parameters: r#""#,
    returned_value: r#"`Bitmap` of elements occurring an odd number of times in the group."#,
    examples: r#"SELECT bitmap_to_array(bitmap_xor_agg(users)) FROM daily_users;"#,
    introduced_in: r#"0.1.17"#,
    categories: r#"Aggregate Functions"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_INT_DIV: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the integer quotient of `a / b`, truncating toward zero. Raises `ILLEGAL_DIVISION` when dividing by zero, on signed `MIN / -1`, or when a floating-point quotient falls outside the integer result range."#,
    syntax: r#"int_div(a, b)"#,
    arguments: r#"- `a` — Dividend (integer, float, or `Decimal`).
- `b` — Divisor (integer, float, or `Decimal`)."#,
    parameters: r#""#,
    returned_value: r#"Integer quotient with the dividend's integer width and signedness if either operand is signed."#,
    examples: r#"SELECT int_div(7, 2), int_div(-7, 2);"#,
    introduced_in: r#"0.1.18"#,
    categories: r#"Arithmetic"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_RANDOM_FLOAT64: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a pseudo-random `Float64` value uniformly distributed in the half-open interval `[0.0, 1.0)` with 53 bits of precision."#,
    syntax: r#"random_float64([x])"#,
    arguments: r#"- `x` — Optional ignored argument used to prevent common subexpression elimination when called multiple times in one query."#,
    parameters: r#""#,
    returned_value: r#"A pseudo-random `Float64` in `[0.0, 1.0)`."#,
    examples: r#"SELECT random_float64();"#,
    introduced_in: r#"0.1.18"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RANDOM_UNIFORM: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a pseudo-random `Float64` uniformly distributed in `[min, max)` (or `min` when `min = max`)."#,
    syntax: r#"random_uniform(min, max[, x])"#,
    arguments: r#"- `min` — Finite lower bound (numeric).
- `max` — Finite upper bound (numeric, must satisfy `min <= max`).
- `x` — Optional ignored argument to prevent common subexpression elimination."#,
    parameters: r#""#,
    returned_value: r#"A pseudo-random `Float64` in `[min, max)`."#,
    examples: r#"SELECT random_uniform(10, 20);"#,
    introduced_in: r#"0.1.18"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RANDOM_NORMAL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a pseudo-random `Float64` drawn from a normal (Gaussian) distribution with mean `mean` and standard deviation `stddev` (defaults to standard normal `mean = 0`, `stddev = 1`)."#,
    syntax: r#"random_normal([mean, stddev[, x]])"#,
    arguments: r#"- `mean` — Optional finite mean (default `0.0`).
- `stddev` — Optional finite standard deviation `>= 0` (default `1.0`).
- `x` — Optional ignored argument to prevent common subexpression elimination."#,
    parameters: r#""#,
    returned_value: r#"A normally distributed `Float64`."#,
    examples: r#"SELECT random_normal(), random_normal(100, 15);"#,
    introduced_in: r#"0.1.18"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RANDOM_EXPONENTIAL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a pseudo-random `Float64` drawn from an exponential distribution with rate parameter `lambda > 0` (mean `1 / lambda`)."#,
    syntax: r#"random_exponential(lambda[, x])"#,
    arguments: r#"- `lambda` — Finite rate parameter `> 0`.
- `x` — Optional ignored argument to prevent common subexpression elimination."#,
    parameters: r#""#,
    returned_value: r#"A non-negative exponentially distributed `Float64`."#,
    examples: r#"SELECT random_exponential(0.5);"#,
    introduced_in: r#"0.1.18"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RANDOM_POISSON: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a pseudo-random `UInt64` drawn from a Poisson distribution with mean/rate `lambda >= 0`."#,
    syntax: r#"random_poisson(lambda[, x])"#,
    arguments: r#"- `lambda` — Finite mean/rate parameter in `[0, 1e15]`.
- `x` — Optional ignored argument to prevent common subexpression elimination."#,
    parameters: r#""#,
    returned_value: r#"A Poisson-distributed `UInt64` event count."#,
    examples: r#"SELECT random_poisson(5.0);"#,
    introduced_in: r#"0.1.18"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RANDOM_BERNOULLI: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns `1` with probability `p` and `0` with probability `1 - p`."#,
    syntax: r#"random_bernoulli(p[, x])"#,
    arguments: r#"- `p` — Finite success probability in `[0, 1]`.
- `x` — Optional ignored argument to prevent common subexpression elimination."#,
    parameters: r#""#,
    returned_value: r#"`UInt8` (`0` or `1`)."#,
    examples: r#"SELECT random_bernoulli(0.25);"#,
    introduced_in: r#"0.1.18"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RANDOM_BINOMIAL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a pseudo-random `UInt64` drawn from a binomial distribution `Bin(n, p)` representing the number of successes in `n` independent trials with success probability `p`."#,
    syntax: r#"random_binomial(n, p[, x])"#,
    arguments: r#"- `n` — Non-negative integer number of trials in `[0, 1e15]`.
- `p` — Finite success probability in `[0, 1]`.
- `x` — Optional ignored argument to prevent common subexpression elimination."#,
    parameters: r#""#,
    returned_value: r#"A binomially distributed `UInt64` count in `[0, n]`."#,
    examples: r#"SELECT random_binomial(100, 0.3);"#,
    introduced_in: r#"0.1.18"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_RANDOM_ZIPF: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a pseudo-random 1-based rank in `[1, n]` drawn from a Zipf distribution with skewness exponent `s > 0` (`P(k) ∝ k^(-s)`)."#,
    syntax: r#"random_zipf(s, n[, x])"#,
    arguments: r#"- `s` — Finite skewness exponent `> 0`.
- `n` — Positive integer number of elements in `[1, 1e15]`.
- `x` — Optional ignored argument to prevent common subexpression elimination."#,
    parameters: r#""#,
    returned_value: r#"A Zipf-distributed `UInt64` rank in `[1, n]`."#,
    examples: r#"SELECT random_zipf(1.2, 1000);"#,
    introduced_in: r#"0.1.18"#,
    categories: r#"Random Number"#,
    deterministic: Some(false),
    higher_order: Some(false),
};

pub static DOC_BINOM: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the exact binomial coefficient `C(n, k)` (the number of ways to choose `k` items from `n`). Returns `0` when `k < 0` or `k > n`."#,
    syntax: r#"binom(n, k)"#,
    arguments: r#"- `n` — Non-negative integer total count.
- `k` — Integer subset size."#,
    parameters: r#""#,
    returned_value: r#"`Int64` binomial coefficient."#,
    examples: r#"SELECT binom(10, 3);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_CBRT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the real cube root of `x`."#,
    syntax: r#"cbrt(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Float64` cube root of `x`."#,
    examples: r#"SELECT cbrt(27);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_CEILING: FunctionDocumentation = FunctionDocumentation {
    description: r#"Alias of `ceil`: rounds `x` up toward positive infinity to `N` decimal places."#,
    syntax: r#"ceiling(x[, N])"#,
    arguments: r#"- `x` — Numeric value.
- `N` — Optional integer number of decimal places (default `0`)."#,
    parameters: r#""#,
    returned_value: r#"Rounded value of the same numeric type as `x`."#,
    examples: r#"SELECT ceiling(2.1);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Rounding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_CLAMP: FunctionDocumentation = FunctionDocumentation {
    description: r#"Constrains `x` to the closed interval `[min_val, max_val]`."#,
    syntax: r#"clamp(x, min_val, max_val)"#,
    arguments: r#"- `x` — Numeric value to clamp.
- `min_val` — Lower bound.
- `max_val` — Upper bound (must be `>= min_val`)."#,
    parameters: r#""#,
    returned_value: r#"Clamped value in the common numeric supertype."#,
    examples: r#"SELECT clamp(15, 0, 10);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_COMBINATION: FunctionDocumentation = FunctionDocumentation {
    description: r#"Alias of `binom`: computes the exact binomial coefficient `C(n, k)`."#,
    syntax: r#"combination(n, k)"#,
    arguments: r#"- `n` — Non-negative integer total count.
- `k` — Integer subset size."#,
    parameters: r#""#,
    returned_value: r#"`Int64` binomial coefficient."#,
    examples: r#"SELECT combination(5, 2);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_COT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the cotangent (`1 / tan(x)`) of angle `x` in radians."#,
    syntax: r#"cot(x)"#,
    arguments: r#"- `x` — Angle in radians."#,
    parameters: r#""#,
    returned_value: r#"`Float64` cotangent of `x`."#,
    examples: r#"SELECT cot(radians(45));"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_DIV: FunctionDocumentation = FunctionDocumentation {
    description: r#"Alias of `int_div`: returns the truncating integer quotient of `a / b`."#,
    syntax: r#"div(a, b)"#,
    arguments: r#"- `a` — Dividend.
- `b` — Divisor."#,
    parameters: r#""#,
    returned_value: r#"Integer quotient truncated toward zero."#,
    examples: r#"SELECT div(7, 2);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Arithmetic"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_DIV0: FunctionDocumentation = FunctionDocumentation {
    description: r#"Divides `x` by `y` in `Float64`, returning `0.0` instead of `Inf`/`NaN` when `y` is zero."#,
    syntax: r#"div0(x, y)"#,
    arguments: r#"- `x` — Dividend.
- `y` — Divisor."#,
    parameters: r#""#,
    returned_value: r#"`Float64` quotient, or `0.0` if `y = 0`."#,
    examples: r#"SELECT div0(10, 0);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Arithmetic"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ERF: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the Gauss error function `erf(x)`."#,
    syntax: r#"erf(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Float64` error function value in `[-1, 1]`."#,
    examples: r#"SELECT erf(1.0);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ERFC: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the complementary error function `1 - erf(x)` with full precision for large positive `x`."#,
    syntax: r#"erfc(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Float64` complementary error function value."#,
    examples: r#"SELECT erfc(1.0);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_EVEN: FunctionDocumentation = FunctionDocumentation {
    description: r#"Rounds `x` away from zero to the nearest even integer."#,
    syntax: r#"even(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Float64` even integer."#,
    examples: r#"SELECT even(2.9);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Rounding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_EXP2: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns `2` raised to the power `x`."#,
    syntax: r#"exp2(x)"#,
    arguments: r#"- `x` — Exponent."#,
    parameters: r#""#,
    returned_value: r#"`Float64` value of `2^x`."#,
    examples: r#"SELECT exp2(10);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_EXPM1: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns `exp(x) - 1` with high precision for values of `x` close to zero."#,
    syntax: r#"expm1(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Float64` value of `e^x - 1`."#,
    examples: r#"SELECT expm1(0);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_FACTORIAL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the exact integer factorial `n!` for `n` between `0` and `33`."#,
    syntax: r#"factorial(n)"#,
    arguments: r#"- `n` — Integer in `0..=33`."#,
    parameters: r#""#,
    returned_value: r#"`Int128` factorial of `n`."#,
    examples: r#"SELECT factorial(5);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_FDIV: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the floor of floating-point division `floor(x / y)`."#,
    syntax: r#"fdiv(x, y)"#,
    arguments: r#"- `x` — Dividend.
- `y` — Divisor."#,
    parameters: r#""#,
    returned_value: r#"`Float64` floor quotient."#,
    examples: r#"SELECT fdiv(5, 2);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Arithmetic"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_FMOD: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the IEEE 754 floating-point remainder of `x / y`."#,
    syntax: r#"fmod(x, y)"#,
    arguments: r#"- `x` — Dividend.
- `y` — Divisor."#,
    parameters: r#""#,
    returned_value: r#"`Float64` remainder."#,
    examples: r#"SELECT fmod(5.5, 2.0);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Arithmetic"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_GAMMA: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the gamma function `Γ(x)` (for positive integer `n`, `gamma(n) = (n - 1)!`)."#,
    syntax: r#"gamma(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Float64` value of `Γ(x)`."#,
    examples: r#"SELECT gamma(5);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_GCD: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the non-negative greatest common divisor of two integers (`gcd(0, 0) = 0`)."#,
    syntax: r#"gcd(a, b)"#,
    arguments: r#"- `a` — First integer.
- `b` — Second integer."#,
    parameters: r#""#,
    returned_value: r#"Greatest common divisor as a 64- or 128-bit integer."#,
    examples: r#"SELECT gcd(42, 56);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_HYPOT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes `sqrt(x^2 + y^2)` without intermediate overflow or underflow."#,
    syntax: r#"hypot(x, y)"#,
    arguments: r#"- `x` — First leg.
- `y` — Second leg."#,
    parameters: r#""#,
    returned_value: r#"`Float64` hypotenuse length."#,
    examples: r#"SELECT hypot(3, 4);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LCM: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the non-negative least common multiple of two integers (`lcm(0, x) = 0`)."#,
    syntax: r#"lcm(a, b)"#,
    arguments: r#"- `a` — First integer.
- `b` — Second integer."#,
    parameters: r#""#,
    returned_value: r#"Least common multiple as a 64- or 128-bit integer."#,
    examples: r#"SELECT lcm(42, 56);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LGAMMA: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the natural logarithm of the absolute value of the gamma function `ln(|Γ(x)|)`."#,
    syntax: r#"lgamma(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Float64` value of `ln(|Γ(x)|)`."#,
    examples: r#"SELECT lgamma(5);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LOG: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the base-10 logarithm `log(x)` when called with one argument, or the base-`base` logarithm `log(base, x)` when called with two arguments."#,
    syntax: r#"log(x) / log(base, x)"#,
    arguments: r#"- `x` — Positive numeric value (or `base, x` for arbitrary base)."#,
    parameters: r#""#,
    returned_value: r#"`Float64` logarithm."#,
    examples: r#"SELECT log(100), log(2, 8);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_LOG1P: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns `ln(1 + x)` with high precision for values of `x` close to zero."#,
    syntax: r#"log1p(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Float64` value of `ln(1 + x)`."#,
    examples: r#"SELECT log1p(0);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_NEXTAFTER: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the next representable `Float64` value after `x` in the direction of `y`."#,
    syntax: r#"nextafter(x, y)"#,
    arguments: r#"- `x` — Starting numeric value.
- `y` — Direction value."#,
    parameters: r#""#,
    returned_value: r#"Adjacent `Float64` value toward `y`."#,
    examples: r#"SELECT nextafter(1.0, 2.0);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_POWER: FunctionDocumentation = FunctionDocumentation {
    description: r#"Alias of `pow`: raises `x` to the power `y`."#,
    syntax: r#"power(x, y)"#,
    arguments: r#"- `x` — Base.
- `y` — Exponent."#,
    parameters: r#""#,
    returned_value: r#"`Float64` value of `x^y`."#,
    examples: r#"SELECT power(2, 10);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ROUND_EVEN: FunctionDocumentation = FunctionDocumentation {
    description: r#"Rounds `x` to `N` decimal places using banker's rounding (ties to the nearest even digit)."#,
    syntax: r#"round_even(x[, N])"#,
    arguments: r#"- `x` — Numeric value.
- `N` — Optional integer number of decimal places (default `0`)."#,
    parameters: r#""#,
    returned_value: r#"Rounded value of the same numeric type as `x`."#,
    examples: r#"SELECT round_even(2.5), round_even(3.5);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Rounding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_ROUNDBANKERS: FunctionDocumentation = FunctionDocumentation {
    description: r#"Alias of `round_even`: rounds `x` to `N` decimal places using banker's rounding (ties to even)."#,
    syntax: r#"roundbankers(x[, N])"#,
    arguments: r#"- `x` — Numeric value.
- `N` — Optional integer number of decimal places (default `0`)."#,
    parameters: r#""#,
    returned_value: r#"Rounded value of the same numeric type as `x`."#,
    examples: r#"SELECT roundbankers(2.5);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Rounding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SAFE_DIVIDE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Divides `x` by `y` in `Float64`, returning `NULL` when `y` is zero."#,
    syntax: r#"safe_divide(x, y)"#,
    arguments: r#"- `x` — Dividend.
- `y` — Divisor."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` quotient, or `NULL` if `y = 0`."#,
    examples: r#"SELECT safe_divide(10, 0);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Arithmetic"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SIGNBIT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns `1` if the IEEE 754 sign bit of `x` is set (including `-0.0` and `-inf`), else `0`."#,
    syntax: r#"signbit(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`UInt8` (`0` or `1`)."#,
    examples: r#"SELECT signbit(-0.0), signbit(0.0);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_TRUNCATE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Alias of `trunc`: truncates `x` toward zero to `N` decimal places."#,
    syntax: r#"truncate(x[, N])"#,
    arguments: r#"- `x` — Numeric value.
- `N` — Optional integer number of decimal places (default `0`)."#,
    parameters: r#""#,
    returned_value: r#"Truncated value of the same numeric type as `x`."#,
    examples: r#"SELECT truncate(-2.9);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Rounding"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_WIDTH_BUCKET: FunctionDocumentation = FunctionDocumentation {
    description: r#"Assigns `x` to an equi-width histogram bucket in `0..=count+1` over `[min_val, max_val)` (supports ascending and descending bounds)."#,
    syntax: r#"width_bucket(x, min_val, max_val, count)"#,
    arguments: r#"- `x` — Numeric value to classify.
- `min_val` — Finite lower bound.
- `max_val` — Finite upper bound (distinct from `min_val`).
- `count` — Positive integer number of buckets."#,
    parameters: r#""#,
    returned_value: r#"`Int64` bucket index (`0` below range, `1..=count` in range, `count + 1` above range)."#,
    examples: r#"SELECT width_bucket(5.3, 0.2, 10.6, 5);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Mathematical"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_XOR: FunctionDocumentation = FunctionDocumentation {
    description: r#"Alias of `bit_xor`: computes the bitwise exclusive OR of two integers."#,
    syntax: r#"xor(a, b)"#,
    arguments: r#"- `a` — First integer.
- `b` — Second integer."#,
    parameters: r#""#,
    returned_value: r#"Bitwise XOR of `a` and `b`."#,
    examples: r#"SELECT xor(12, 10);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Bit"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_PRODUCT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the product of all non-NULL values in a group (`NULL` for an empty group)."#,
    syntax: r#"product(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` product."#,
    examples: r#"SELECT product(x) FROM (VALUES (2), (3), (4)) AS t(x);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_SKEWNESS: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the adjusted Fisher-Pearson sample skewness of all non-NULL values (`NULL` when fewer than 3 values or zero variance)."#,
    syntax: r#"skewness(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` sample skewness."#,
    examples: r#"SELECT skewness(x) FROM (VALUES (1), (2), (10)) AS t(x);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_KURTOSIS: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the unbiased sample excess kurtosis of all non-NULL values (`NULL` when fewer than 4 values or zero variance)."#,
    syntax: r#"kurtosis(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` sample excess kurtosis."#,
    examples: r#"SELECT kurtosis(x) FROM (VALUES (1), (2), (3), (4)) AS t(x);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_KURTOSIS_POP: FunctionDocumentation = FunctionDocumentation {
    description: r#"Computes the population excess kurtosis of all non-NULL values (`NULL` when empty or zero variance)."#,
    syntax: r#"kurtosis_pop(x)"#,
    arguments: r#"- `x` — Numeric value."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` population excess kurtosis."#,
    examples: r#"SELECT kurtosis_pop(x) FROM (VALUES (1), (2), (3), (4)) AS t(x);"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_REGR_COUNT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the number of non-NULL `(y, x)` pairs."#,
    syntax: r#"regr_count(y, x)"#,
    arguments: r#"- `y` — Dependent numeric variable.
- `x` — Independent numeric variable."#,
    parameters: r#""#,
    returned_value: r#"`UInt64` count of valid pairs."#,
    examples: r#"SELECT regr_count(y, x) FROM t;"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_REGR_AVGX: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the mean of `x` over all non-NULL `(y, x)` pairs."#,
    syntax: r#"regr_avgx(y, x)"#,
    arguments: r#"- `y` — Dependent numeric variable.
- `x` — Independent numeric variable."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` mean of `x`."#,
    examples: r#"SELECT regr_avgx(y, x) FROM t;"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_REGR_AVGY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the mean of `y` over all non-NULL `(y, x)` pairs."#,
    syntax: r#"regr_avgy(y, x)"#,
    arguments: r#"- `y` — Dependent numeric variable.
- `x` — Independent numeric variable."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` mean of `y`."#,
    examples: r#"SELECT regr_avgy(y, x) FROM t;"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_REGR_SXX: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the sum of squares `Σ(x - avg(x))²` over non-NULL `(y, x)` pairs."#,
    syntax: r#"regr_sxx(y, x)"#,
    arguments: r#"- `y` — Dependent numeric variable.
- `x` — Independent numeric variable."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` sum of squared deviations of `x`."#,
    examples: r#"SELECT regr_sxx(y, x) FROM t;"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_REGR_SYY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the sum of squares `Σ(y - avg(y))²` over non-NULL `(y, x)` pairs."#,
    syntax: r#"regr_syy(y, x)"#,
    arguments: r#"- `y` — Dependent numeric variable.
- `x` — Independent numeric variable."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` sum of squared deviations of `y`."#,
    examples: r#"SELECT regr_syy(y, x) FROM t;"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_REGR_SXY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the sum of products `Σ(x - avg(x))(y - avg(y))` over non-NULL `(y, x)` pairs."#,
    syntax: r#"regr_sxy(y, x)"#,
    arguments: r#"- `y` — Dependent numeric variable.
- `x` — Independent numeric variable."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` cross-deviation sum."#,
    examples: r#"SELECT regr_sxy(y, x) FROM t;"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_REGR_SLOPE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the slope of the ordinary least-squares line `y = slope * x + intercept` over non-NULL `(y, x)` pairs."#,
    syntax: r#"regr_slope(y, x)"#,
    arguments: r#"- `y` — Dependent numeric variable.
- `x` — Independent numeric variable."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` regression slope."#,
    examples: r#"SELECT regr_slope(y, x) FROM t;"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_REGR_INTERCEPT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the y-intercept of the ordinary least-squares line `y = slope * x + intercept` over non-NULL `(y, x)` pairs."#,
    syntax: r#"regr_intercept(y, x)"#,
    arguments: r#"- `y` — Dependent numeric variable.
- `x` — Independent numeric variable."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` regression y-intercept."#,
    examples: r#"SELECT regr_intercept(y, x) FROM t;"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_REGR_R2: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns the coefficient of determination (`R²`) of the linear regression of `y` on `x` over non-NULL `(y, x)` pairs."#,
    syntax: r#"regr_r2(y, x)"#,
    arguments: r#"- `y` — Dependent numeric variable.
- `x` — Independent numeric variable."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Float64)` coefficient of determination."#,
    examples: r#"SELECT regr_r2(y, x) FROM t;"#,
    introduced_in: r#"0.1.19"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_REGEX_REPLACE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Replaces matches of a regular expression in a string with a replacement template, supporting capture references (`\1`..`\9`, `$1`..`$9`, `\0`, `$0`, `$&`) and optional flags (`g`, `i`, `m`, `s`, `c`)."#,
    syntax: r#"regex_replace(haystack, pattern, replacement[, flags])"#,
    arguments: r#"- `haystack` — Input string.
- `pattern` — Regular expression pattern.
- `replacement` — Replacement template string.
- `flags` — Optional flag string (`g` for global, `i` for case-insensitive, `m` for multi-line, `s` for dot-matches-newline, `c` for case-sensitive)."#,
    parameters: r#""#,
    returned_value: r#"The transformed string. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT regex_replace('foo-123-bar-456', '[0-9]+', 'X', 'g');
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Strings"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_SPLIT_PART: FunctionDocumentation = FunctionDocumentation {
    description: r#"Splits a string on a delimiter and returns the requested 1-based field (or negative index counting from the end), returning an empty string when the index is out of range."#,
    syntax: r#"split_part(str, delimiter, n)"#,
    arguments: r#"- `str` — Input string.
- `delimiter` — Separator string.
- `n` — 1-based field index (negative values count from the right; `0` raises an error)."#,
    parameters: r#""#,
    returned_value: r#"The selected field or an empty string if out of range. [`String`](/reference/data-types/string)"#,
    examples: r#"```sql
SELECT split_part('a.b.c', '.', 2);
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Strings"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_DATE_TRUNC: FunctionDocumentation = FunctionDocumentation {
    description: r#"Truncates a date or timestamp down to the specified calendar or time unit (`microsecond`, `millisecond`, `second`, `minute`, `hour`, `day`, `week`, `month`, `quarter`, `year`), optionally in a specific time zone."#,
    syntax: r#"date_trunc(unit, value[, timezone])"#,
    arguments: r#"- `unit` — Truncation unit string.
- `value` — Input `Date`, `Date32`, `DateTime`, or `DateTime64` value.
- `timezone` — Optional IANA time zone name."#,
    parameters: r#""#,
    returned_value: r#"Truncated temporal value matching the input type family."#,
    examples: r#"```sql
SELECT date_trunc('month', to_datetime('2026-04-19 14:35:22'));
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_DATE_PART: FunctionDocumentation = FunctionDocumentation {
    description: r#"Extracts a numeric date or time field (`year`, `quarter`, `month`, `week`, `day`, `dow`, `isodow`, `doy`, `hour`, `minute`, `second`, `millisecond`, `microsecond`, `nanosecond`, `epoch`, etc.) from a temporal value. Also backs the SQL `EXTRACT(field FROM expr)` syntax."#,
    syntax: r#"date_part(field, value[, timezone])"#,
    arguments: r#"- `field` — Field name to extract.
- `value` — Input `Date`, `Date32`, `DateTime`, `DateTime64`, `Time`, or `Time64` value.
- `timezone` — Optional IANA time zone name."#,
    parameters: r#""#,
    returned_value: r#"Extracted numeric component as `Int64` (or `Float64` for `epoch`)."#,
    examples: r#"```sql
SELECT date_part('year', to_date('2026-04-19')), EXTRACT(MONTH FROM to_date('2026-04-19'));
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_PARSE_DATETIME: FunctionDocumentation = FunctionDocumentation {
    description: r#"Parses a string into a `DateTime64(6)` timestamp using an explicit strftime-style format string (`%Y`, `%m`, `%d`, `%H`, `%M`, `%S`, `%f`, `%z`, `%Z`, `%s`, etc.) and an optional time zone."#,
    syntax: r#"parse_datetime(text, format[, timezone])"#,
    arguments: r#"- `text` — Input date/time string.
- `format` — Format template using `%` specifiers.
- `timezone` — Optional IANA time zone name."#,
    parameters: r#""#,
    returned_value: r#"Parsed timestamp as `DateTime64(6)` (or `DateTime64(6, timezone)`)."#,
    examples: r#"```sql
SELECT parse_datetime('19/04/2026 14:30:05', '%d/%m/%Y %H:%M:%S');
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_PARSE_DATETIME_OR_NULL: FunctionDocumentation = FunctionDocumentation {
    description: r#"Parses a string into a `Nullable(DateTime64(6))` timestamp using an explicit strftime-style format string, returning `NULL` when an input value does not match the format or represents an invalid date/time."#,
    syntax: r#"parse_datetime_or_null(text, format[, timezone])"#,
    arguments: r#"- `text` — Input date/time string.
- `format` — Format template using `%` specifiers.
- `timezone` — Optional IANA time zone name."#,
    parameters: r#""#,
    returned_value: r#"Parsed timestamp as `Nullable(DateTime64(6))` or `NULL` on parse failure."#,
    examples: r#"```sql
SELECT parse_datetime_or_null('not-a-date', '%Y-%m-%d');
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Dates and Times"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSON_BUILD_OBJECT: FunctionDocumentation = FunctionDocumentation {
    description: r#"Constructs a JSON object string from an even number of alternating key and value arguments, encoding SQL `NULL` values as JSON `null`."#,
    syntax: r#"json_build_object([key1, val1, ...])"#,
    arguments: r#"- `keyN` — Non-NULL string key.
- `valN` — Value of any supported SQL type."#,
    parameters: r#""#,
    returned_value: r#"JSON object encoded as a [`String`](/reference/data-types/string)."#,
    examples: r#"```sql
SELECT json_build_object('id', 1, 'name', 'alice', 'active', true);
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSON_BUILD_ARRAY: FunctionDocumentation = FunctionDocumentation {
    description: r#"Constructs a JSON array string from zero or more arguments of any SQL types, encoding SQL `NULL` values as JSON `null`."#,
    syntax: r#"json_build_array([val1, val2, ...])"#,
    arguments: r#"- `valN` — Value of any supported SQL type."#,
    parameters: r#""#,
    returned_value: r#"JSON array encoded as a [`String`](/reference/data-types/string)."#,
    examples: r#"```sql
SELECT json_build_array(1, 'two', true, NULL);
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSON_SET: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a modified copy of a JSON document after inserting or updating values at one or more JSONPath (`$.a.b[0]`) or path-array (`['a', 'b']`) locations."#,
    syntax: r#"json_set(doc, path1, val1[, path2, val2, ...])"#,
    arguments: r#"- `doc` — Input JSON string.
- `pathN` — JSONPath string or `Array(String)` path.
- `valN` — Value to insert or replace at `pathN`."#,
    parameters: r#""#,
    returned_value: r#"Updated JSON document string (or `NULL` if `doc` is `NULL`)."#,
    examples: r#"```sql
SELECT json_set('{"a": 1}', '$.b', 2);
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_JSON_REMOVE: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns a modified copy of a JSON document after removing one or more JSONPath (`$.a.b[0]`) or path-array (`['a', 'b']`) locations if present."#,
    syntax: r#"json_remove(doc, path1[, path2, ...])"#,
    arguments: r#"- `doc` — Input JSON string.
- `pathN` — JSONPath string or `Array(String)` path to remove."#,
    parameters: r#""#,
    returned_value: r#"Updated JSON document string (or `NULL` if `doc` is `NULL`)."#,
    examples: r#"```sql
SELECT json_remove('{"a": 1, "b": 2}', '$.a');
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"JSON"#,
    deterministic: Some(true),
    higher_order: Some(false),
};

pub static DOC_BOOL_AND: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns `true` if every non-NULL input value in the group is true (non-zero), `false` if any non-NULL input is false (zero), or `NULL` if there are no non-NULL inputs. Also available as `every`."#,
    syntax: r#"bool_and(expr)"#,
    arguments: r#"- `expr` — Boolean or native integer expression."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Bool)` logical conjunction across the group."#,
    examples: r#"```sql
SELECT bool_and(active) FROM users;
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_BOOL_OR: FunctionDocumentation = FunctionDocumentation {
    description: r#"Returns `true` if at least one non-NULL input value in the group is true (non-zero), `false` if all non-NULL inputs are false (zero), or `NULL` if there are no non-NULL inputs."#,
    syntax: r#"bool_or(expr)"#,
    arguments: r#"- `expr` — Boolean or native integer expression."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(Bool)` logical disjunction across the group."#,
    examples: r#"```sql
SELECT bool_or(has_error) FROM events;
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_JSON_AGG: FunctionDocumentation = FunctionDocumentation {
    description: r#"Aggregates all input values in a group (including SQL `NULL` values as JSON `null`) into a single JSON array string, returning `NULL` for an empty group."#,
    syntax: r#"json_agg(expr)"#,
    arguments: r#"- `expr` — Expression of any supported SQL type."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(String)` containing a JSON array, or `NULL` when the group is empty."#,
    examples: r#"```sql
SELECT dept, json_agg(name) FROM employees GROUP BY dept;
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};

pub static DOC_JSON_OBJECT_AGG: FunctionDocumentation = FunctionDocumentation {
    description: r#"Aggregates key/value pairs in a group into a single JSON object string, preserving SQL `NULL` values as JSON `null` and returning `NULL` for an empty group. Duplicate keys keep the last value in first-seen key order; `NULL` keys raise an error."#,
    syntax: r#"json_object_agg(key, value)"#,
    arguments: r#"- `key` — Non-NULL string key expression.
- `value` — Value expression of any supported SQL type."#,
    parameters: r#""#,
    returned_value: r#"`Nullable(String)` containing a JSON object, or `NULL` when the group is empty."#,
    examples: r#"```sql
SELECT user_id, json_object_agg(setting_key, setting_val) FROM user_settings GROUP BY user_id;
```"#,
    introduced_in: r#"0.1.41"#,
    categories: r#"Aggregate Functions"#,
    deterministic: None,
    higher_order: None,
};
