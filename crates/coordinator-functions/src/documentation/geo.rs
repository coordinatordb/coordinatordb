/*! Embedded documentation for geospatial functions. */

use super::FunctionDocumentation;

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
