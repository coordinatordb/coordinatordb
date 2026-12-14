/*!
 * The order of the values of every type: what `ORDER BY`, `min` and `max`, sorted
 * merges, and index keys sort by. Values compare type by
 * type, and the `orderings` golden test checks it against the engine's `ORDER BY`.
 *
 * | Types | Order |
 * |---|---|
 * | integers, `Bool`, dates and times, `Decimal`, `Interval`, `IPv4` | numeric; the values of one `Decimal` type share its scale, so their unscaled values compare |
 * | `Enum8`, `Enum16` | by the element's number, not its name |
 * | `Float16`, `BFloat16`, `Float32`, `Float64` | numeric, `-0.0` equal to `0.0`; every NaN equal to every other NaN and placed by [`NullOrder`] |
 * | `UUID` | by its last 8 bytes, then its first 8: the engine compares a UUID's two 64-bit halves low half first |
 * | `IPv6` | by its 16 bytes |
 * | `String` | by its bytes under the collation, a prefix first |
 * | `FixedString(N)` | by its N bytes; a collation applies only to `String` |
 * | `Array`, `Nested`, `QBit`, `Ring`..`MultiPolygon` | element by element, a prefix first |
 * | `Tuple`, `Point` | element by element |
 * | `Map` | as an array of key-value tuples, in the stored order |
 * | `Nullable`, `LowCardinality`, `SimpleAggregateFunction` | as the inner type |
 * | `Variant`, `Geometry` | by discriminator, then by the member's order; an ordinary `Variant` numbers its members in the order of their sorted names |
 * | `Dynamic` | by the name of the value's type, then by that type's order |
 * | `JSON` | as a map sorted by path: path by path, the path, then its value |
 * | `AggregateFunction` | by the bytes of the state |
 *
 * NULL of any type, a `Variant`'s, a `Dynamic`'s, and a `JSON` path's included, is equal
 * to NULL and placed by [`NullOrder`], as is NaN among numbers. A collation reaches the
 * strings inside an `Array`, a `Tuple`, a `Map`, a `Nullable`, and a `LowCardinality`,
 * but not inside a `Variant`, a `Dynamic`, or a `JSON` value, which
 * compare their nested values without one.
 *
 * The engine refuses to sort by `QBit` and `AggregateFunction`, whose order means
 * nothing, and by `Variant`, `Dynamic`, and `JSON` unless
 * `allow_suspicious_types_in_order_by` is on. This module orders them all, so the order
 * is total over every type; which of them SQL may sort by is the planner's decision.
 *
 * Grouping does not use this order. `GROUP BY` and `DISTINCT` compare keys by their
 * bits, as the engine's hash tables do, which is `Value`'s own `Eq` and `Hash`: `0.0`
 * and `-0.0` are two keys, and so are two NaNs with different payloads, while this order
 * calls each pair equal.
 */

use std::cmp::Ordering;

use crate::num::u128_from_limbs;
use crate::{Collation, DataType, GeoKind, JsonDef, JsonObject, Value, compare_bytes};

/**
 * Where NULL and NaN go in a comparison. NULL is
 * beyond every other value, NaN included, and NaN beyond every other number.
 *
 * # Examples
 *
 * ```
 * use std::cmp::Ordering;
 *
 * use coordinator_types::{compare_values, Collation, DataType, Value, NullOrder};
 *
 * let t = DataType::from_name("Nullable(Float64)").unwrap();
 * let (null, nan, one) = (Value::Null, Value::Float64(f64::NAN), Value::Float64(1.0));
 * assert_eq!(compare_values(&t, &nan, &one, NullOrder::Greatest, Collation::Binary), Ordering::Greater);
 * assert_eq!(compare_values(&t, &null, &nan, NullOrder::Greatest, Collation::Binary), Ordering::Greater);
 * assert_eq!(compare_values(&t, &nan, &one, NullOrder::Least, Collation::Binary), Ordering::Less);
 * ```
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum NullOrder {
    /** NULL and NaN are greater than the other values: ascending `NULLS LAST`. */
    #[default]
    Greatest,
    /** NULL and NaN are less than the other values: ascending `NULLS FIRST`. */
    Least,
}

impl NullOrder {
    /** How NULL (or NaN) compares with a value that is not. */
    fn of_null(self) -> Ordering {
        match self {
            NullOrder::Greatest => Ordering::Greater,
            NullOrder::Least => Ordering::Less,
        }
    }
}

/**
 * The order of one `ORDER BY` key: its direction, where its NULLs and NaNs go, and the
 * collation of its strings. The default, [`SortOrder::ASC`], is the engine's plain
 * `ORDER BY x`.
 *
 * NULL and NaN stay at the end the key names in both directions:
 * `NULLS LAST` (the default for `ASC` and `DESC` alike) puts NaN after the numbers and
 * NULL after NaN, and `NULLS FIRST` puts NULL first and NaN next.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{DataType, Value, SortOrder};
 *
 * let t = DataType::from_name("Nullable(Float64)").unwrap();
 * let mut values = vec![Value::Null, Value::Float64(f64::NAN), Value::Float64(1.0), Value::Float64(2.0)];
 *
 * values.sort_by(|a, b| SortOrder::DESC.compare(&t, a, b));
 * assert_eq!(values[0], Value::Float64(2.0));
 * assert!(values[2].as_f64().unwrap().is_nan());
 * assert!(values[3].is_null());
 *
 * let nulls_first = SortOrder { nulls_first: true, ..SortOrder::ASC };
 * values.sort_by(|a, b| nulls_first.compare(&t, a, b));
 * assert!(values[0].is_null());
 * assert!(values[1].as_f64().unwrap().is_nan());
 * assert_eq!(values[2], Value::Float64(1.0));
 * ```
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct SortOrder {
    pub descending: bool,
    pub nulls_first: bool,
    pub collation: Collation,
}

impl SortOrder {
    /** `ASC NULLS LAST`, binary. */
    pub const ASC: SortOrder = SortOrder {
        descending: false,
        nulls_first: false,
        collation: Collation::Binary,
    };

    /** `DESC NULLS LAST`, binary. */
    pub const DESC: SortOrder = SortOrder {
        descending: true,
        nulls_first: false,
        collation: Collation::Binary,
    };

    /**
     * The [`NullOrder`] the key compares with before its direction applies:
     * `Greatest` for `ASC NULLS LAST` and `DESC NULLS FIRST`, `Least` for the other two.
     */
    pub fn null_order(self) -> NullOrder {
        // The engine's `nulls_direction` is the direction for NULLS LAST and its opposite
        // for NULLS FIRST, and the comparison it hints is then multiplied by the
        // direction: reversing a descending key flips the hint back.
        if self.descending == self.nulls_first {
            NullOrder::Greatest
        } else {
            NullOrder::Least
        }
    }

    /**
     * Compare `a` and `b`, two values of `ty`, as this key sorts them.
     *
     * # Returns
     *
     * `Less` when `a` comes first, `Greater` when `b` does, and `Equal` when the key
     * does not tell them apart.
     */
    pub fn compare(self, ty: &DataType, a: &Value, b: &Value) -> Ordering {
        let order = compare_values(ty, a, b, self.null_order(), self.collation);
        if self.descending {
            order.reverse()
        } else {
            order
        }
    }
}

/**
 * Compare `a` and `b`, two values of `ty`, in the type's ascending order (see the module
 * documentation), with NULL and NaN placed by `nulls` and the strings of `ty` compared
 * under `collation`.
 *
 * The order is total and consistent for any two values: a value that does not hold the
 * variant its type uses is ordered by its variant, after the well-formed ones of a
 * smaller variant, rather than rejected.
 *
 * # Returns
 *
 * `Less`, `Equal`, or `Greater` as `a` sorts before, with, or after `b`.
 *
 * # Examples
 *
 * ```
 * use std::cmp::Ordering;
 *
 * use coordinator_types::{compare_values, Collation, DataType, Value, NullOrder};
 *
 * let uuid = DataType::Uuid;
 * // A UUID compares by its last 8 bytes first.
 * let (a, b) = (Value::from_u128(1 << 64), Value::from_u128(1));
 * assert_eq!(compare_values(&uuid, &a, &b, NullOrder::Greatest, Collation::Binary), Ordering::Less);
 *
 * let names = DataType::from_name("Array(String)").unwrap();
 * let (a, b) = (Value::Array(Box::new([Value::string("ABC")])), Value::Array(Box::new([Value::string("abc")])));
 * assert_eq!(compare_values(&names, &a, &b, NullOrder::Greatest, Collation::Binary), Ordering::Less);
 * assert_eq!(compare_values(&names, &a, &a, NullOrder::Greatest, Collation::Binary), Ordering::Equal);
 * ```
 */
pub fn compare_values(
    ty: &DataType,
    a: &Value,
    b: &Value,
    nulls: NullOrder,
    collation: Collation,
) -> Ordering {
    if let Some(order) = compare_nulls(a, b, nulls) {
        return order;
    }
    match (ty, a, b) {
        (DataType::Nullable(inner) | DataType::LowCardinality(inner), ..) => {
            compare_values(inner, a, b, nulls, collation)
        }
        (DataType::SimpleAggregateFunction(sig), ..) => {
            compare_values(&sig.args[0], a, b, nulls, collation)
        }
        (DataType::String, Value::String(x), Value::String(y)) => compare_bytes(x, y, collation),
        // The limbs are least significant first, so the low half leads.
        (DataType::Uuid, Value::UInt128(x), Value::UInt128(y)) => x.cmp(y),
        (DataType::Array(element), Value::Array(x), Value::Array(y)) => {
            compare_lists(x, y, |p, q| compare_values(element, p, q, nulls, collation))
        }
        (DataType::QBit(def), Value::Array(x), Value::Array(y)) => compare_lists(x, y, |p, q| {
            compare_values(&def.element, p, q, nulls, collation)
        }),
        (DataType::Nested(def), Value::Array(x), Value::Array(y)) => {
            compare_lists(x, y, |p, q| match (p, q) {
                (Value::Tuple(p), Value::Tuple(q)) => {
                    compare_tuples(&def.elements, p, q, nulls, collation)
                }
                _ => compare_untyped(p, q, nulls),
            })
        }
        (DataType::Tuple(def), Value::Tuple(x), Value::Tuple(y)) => {
            compare_tuples(&def.elements, x, y, nulls, collation)
        }
        (DataType::Map(def), Value::Map(x), Value::Map(y)) => {
            compare_lists(x, y, |(k, v), (l, w)| {
                compare_values(&def.key, k, l, nulls, collation)
                    .then_with(|| compare_values(&def.value, v, w, nulls, collation))
            })
        }
        (DataType::Variant(def), Value::Variant(x), Value::Variant(y)) => {
            x.0.cmp(&y.0)
                .then_with(|| match def.members.get(x.0 as usize) {
                    Some(member) => compare_values(member, &x.1, &y.1, nulls, Collation::Binary),
                    None => compare_untyped(&x.1, &y.1, nulls),
                })
        }
        (DataType::Dynamic { .. }, ..) => compare_dynamic(a, b, nulls),
        (DataType::Json(def), Value::Json(x), Value::Json(y)) => compare_json(def, x, y, nulls),
        (DataType::Geo(kind), ..) => compare_geo(*kind, a, b, nulls),
        // Every other type orders its values by their representation alone.
        _ => compare_untyped(a, b, nulls),
    }
}

/** The order of `a` and `b` when either is NULL, or `None` when neither is. */
fn compare_nulls(a: &Value, b: &Value, nulls: NullOrder) -> Option<Ordering> {
    match (a, b) {
        (Value::Null, Value::Null) => Some(Ordering::Equal),
        (Value::Null, _) => Some(nulls.of_null()),
        (_, Value::Null) => Some(nulls.of_null().reverse()),
        _ => None,
    }
}

/** Two lists element by element, the first difference deciding, then a prefix first. */
fn compare_lists<T>(a: &[T], b: &[T], mut compare: impl FnMut(&T, &T) -> Ordering) -> Ordering {
    for (x, y) in a.iter().zip(b) {
        let order = compare(x, y);
        if order != Ordering::Equal {
            return order;
        }
    }
    a.len().cmp(&b.len())
}

/** Two tuples of the element types `types`, element by element. */
fn compare_tuples(
    types: &[DataType],
    a: &[Value],
    b: &[Value],
    nulls: NullOrder,
    collation: Collation,
) -> Ordering {
    for ((ty, x), y) in types.iter().zip(a).zip(b) {
        let order = compare_values(ty, x, y, nulls, collation);
        if order != Ordering::Equal {
            return order;
        }
    }
    a.len().cmp(&b.len())
}

/** Two numbers held as `Float64`: NaN equal to NaN and placed by `nulls`, `-0.0` equal to `0.0`. */
fn compare_floats(a: f64, b: f64, nulls: NullOrder) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (false, false) => a.partial_cmp(&b).unwrap_or(Ordering::Equal),
        (true, true) => Ordering::Equal,
        (true, false) => nulls.of_null(),
        (false, true) => nulls.of_null().reverse(),
    }
}

/**
 * Two `Dynamic` values: NULL placed by `nulls`, then the names of their types, then
 * their values in their type's order. Types are compared by name,
 * so `String` sorts before `UInt8` whatever the values.
 */
fn compare_dynamic(a: &Value, b: &Value, nulls: NullOrder) -> Ordering {
    if let Some(order) = compare_nulls(a, b, nulls) {
        return order;
    }
    let (Value::Dynamic(x), Value::Dynamic(y)) = (a, b) else {
        return compare_untyped(a, b, nulls);
    };
    let ((x_type, x_value), (y_type, y_value)) = (&**x, &**y);
    // The names are built only for values of two different types; two values of one
    // type, the common case, compare at once.
    if x_type != y_type {
        let by_name = x_type.to_string().cmp(&y_type.to_string());
        if by_name != Ordering::Equal {
            return by_name;
        }
    }
    compare_values(x_type, x_value, y_value, nulls, Collation::Binary)
}

/**
 * Two `JSON` objects as maps sorted by path. A path declared in the type is always
 * present, its NULL included; any other path is present only when it is not NULL.
 */
fn compare_json(def: &JsonDef, a: &JsonObject, b: &JsonObject, nulls: NullOrder) -> Ordering {
    let typed = |path: &str| {
        def.typed_paths
            .binary_search_by(|(p, _)| p.as_ref().cmp(path))
            .ok()
            .map(|i| &def.typed_paths[i].1)
    };
    let present = |entry: &&(Box<str>, Value)| !entry.1.is_null() || typed(&entry.0).is_some();
    let (mut x, mut y) = (
        a.paths.iter().filter(present),
        b.paths.iter().filter(present),
    );
    loop {
        let ((x_path, x_value), (y_path, y_value)) = match (x.next(), y.next()) {
            (Some(p), Some(q)) => (p, q),
            (None, None) => return Ordering::Equal,
            (None, Some(_)) => return Ordering::Less,
            (Some(_), None) => return Ordering::Greater,
        };
        let order = x_path.cmp(y_path).then_with(|| match typed(x_path) {
            Some(ty) => compare_values(ty, x_value, y_value, nulls, Collation::Binary),
            None => compare_dynamic(x_value, y_value, nulls),
        });
        if order != Ordering::Equal {
            return order;
        }
    }
}

/**
 * Two geometry values of `kind`, without building its storage type: a `Point` is a
 * tuple of two floats, a `Geometry` the member it holds, and the other kinds arrays of
 * their parts.
 */
fn compare_geo(kind: GeoKind, a: &Value, b: &Value, nulls: NullOrder) -> Ordering {
    match (kind, a, b) {
        (GeoKind::Point, ..) => compare_untyped(a, b, nulls),
        (GeoKind::Geometry, Value::Variant(x), Value::Variant(y)) => {
            x.0.cmp(&y.0)
                .then_with(|| match GeoKind::GEOMETRY_MEMBERS.get(x.0 as usize) {
                    Some(&member) => compare_geo(member, &x.1, &y.1, nulls),
                    None => compare_untyped(&x.1, &y.1, nulls),
                })
        }
        (_, Value::Array(x), Value::Array(y)) => match kind.part() {
            Some(part) => compare_lists(x, y, |p, q| compare_geo(part, p, q, nulls)),
            None => compare_untyped(a, b, nulls),
        },
        _ => compare_untyped(a, b, nulls),
    }
}

/**
 * Two values by their representation alone: the numeric variants numerically (floats by
 * [`compare_floats`]), strings and states by their bytes, and the containers element by
 * element. Values of two different variants order by the variant.
 */
fn compare_untyped(a: &Value, b: &Value, nulls: NullOrder) -> Ordering {
    if let Some(order) = compare_nulls(a, b, nulls) {
        return order;
    }
    match (a, b) {
        (Value::UInt64(x), Value::UInt64(y)) => x.cmp(y),
        (Value::Int64(x), Value::Int64(y)) => x.cmp(y),
        (Value::Float64(x), Value::Float64(y)) => compare_floats(*x, *y, nulls),
        (Value::UInt128(x), Value::UInt128(y)) => u128_from_limbs(*x).cmp(&u128_from_limbs(*y)),
        (Value::Int128(x), Value::Int128(y)) => {
            (u128_from_limbs(*x) as i128).cmp(&(u128_from_limbs(*y) as i128))
        }
        (Value::UInt256(x), Value::UInt256(y)) => x.cmp(y),
        (Value::Int256(x), Value::Int256(y)) => x.cmp(y),
        (Value::String(x), Value::String(y)) | (Value::AggState(x), Value::AggState(y)) => x.cmp(y),
        (Value::Array(x), Value::Array(y)) | (Value::Tuple(x), Value::Tuple(y)) => {
            compare_lists(x, y, |p, q| compare_untyped(p, q, nulls))
        }
        (Value::Map(x), Value::Map(y)) => compare_lists(x, y, |(k, v), (l, w)| {
            compare_untyped(k, l, nulls).then_with(|| compare_untyped(v, w, nulls))
        }),
        (Value::Variant(x), Value::Variant(y)) => {
            x.0.cmp(&y.0)
                .then_with(|| compare_untyped(&x.1, &y.1, nulls))
        }
        (Value::Dynamic(_), Value::Dynamic(_)) => compare_dynamic(a, b, nulls),
        (Value::Json(x), Value::Json(y)) => compare_lists(&x.paths, &y.paths, |(p, v), (q, w)| {
            p.cmp(q).then_with(|| compare_untyped(v, w, nulls))
        }),
        (Value::Bitmap(x), Value::Bitmap(y)) => x.cmp(y),
        _ => variant_rank(a).cmp(&variant_rank(b)),
    }
}

/** The position of a value's variant in [`Value`]'s declaration. */
fn variant_rank(d: &Value) -> u8 {
    match d {
        Value::Null => 0,
        Value::UInt64(_) => 1,
        Value::Int64(_) => 2,
        Value::Float64(_) => 3,
        Value::UInt128(_) => 4,
        Value::Int128(_) => 5,
        Value::UInt256(_) => 6,
        Value::Int256(_) => 7,
        Value::String(_) => 8,
        Value::Array(_) => 9,
        Value::Tuple(_) => 10,
        Value::Map(_) => 11,
        Value::Variant(_) => 12,
        Value::Dynamic(_) => 13,
        Value::Json(_) => 14,
        Value::AggState(_) => 15,
        Value::Bitmap(_) => 16,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cmp::Ordering::*;

    fn ty(name: &str) -> DataType {
        DataType::from_name(name).unwrap()
    }

    fn cmp(t: &DataType, a: &Value, b: &Value) -> Ordering {
        compare_values(t, a, b, NullOrder::Greatest, Collation::Binary)
    }

    #[test]
    fn floats_place_nan_and_null_at_the_chosen_end() {
        let t = ty("Nullable(Float64)");
        let values = [
            Value::Float64(1.0),
            Value::Null,
            Value::Float64(f64::NAN),
            Value::Float64(f64::NEG_INFINITY),
        ];
        let sorted = |order: SortOrder| {
            let mut v = values.to_vec();
            v.sort_by(|a, b| order.compare(&t, a, b));
            v.iter()
                .map(|d| d.as_f64().map_or("NULL".to_string(), |x| x.to_string()))
                .collect::<Vec<_>>()
        };
        // The engine: ORDER BY x [DESC] [NULLS FIRST] over [1, NULL, nan, -inf].
        assert_eq!(sorted(SortOrder::ASC), ["-inf", "1", "NaN", "NULL"]);
        assert_eq!(sorted(SortOrder::DESC), ["1", "-inf", "NaN", "NULL"]);
        assert_eq!(
            sorted(SortOrder {
                nulls_first: true,
                ..SortOrder::ASC
            }),
            ["NULL", "NaN", "-inf", "1"]
        );
        assert_eq!(
            sorted(SortOrder {
                nulls_first: true,
                ..SortOrder::DESC
            }),
            ["NULL", "NaN", "1", "-inf"]
        );
    }

    #[test]
    fn uuid_compares_low_half_first_and_ipv6_by_bytes() {
        let (high, low) = (Value::from_u128(1 << 64), Value::from_u128(2));
        assert_eq!(cmp(&DataType::Uuid, &high, &low), Less);
        assert_eq!(cmp(&DataType::IPv6, &high, &low), Greater);
        assert_eq!(cmp(&DataType::UInt128, &high, &low), Greater);
    }

    #[test]
    fn wide_signed_values_compare_by_sign() {
        assert_eq!(
            cmp(
                &DataType::Int128,
                &Value::from_i128(-1),
                &Value::from_i128(1)
            ),
            Less
        );
        assert_eq!(
            cmp(
                &ty("Decimal(38, 2)"),
                &Value::from_i128(-150),
                &Value::from_i128(-100)
            ),
            Less
        );
    }

    #[test]
    fn enums_compare_by_number() {
        let t = ty("Enum8('b' = 1, 'a' = 2)");
        assert_eq!(cmp(&t, &Value::Int64(1), &Value::Int64(2)), Less);
    }

    #[test]
    fn arrays_put_a_prefix_first_and_null_elements_by_the_hint() {
        let t = ty("Array(Nullable(UInt8))");
        let a = |items: &[Option<u64>]| {
            Value::Array(
                items
                    .iter()
                    .map(|v| v.map_or(Value::Null, Value::UInt64))
                    .collect(),
            )
        };
        // The engine: ORDER BY over [[1, NULL], [1, 2], [NULL], [1]] gives [1], [1,2], [1,NULL], [NULL].
        let mut values = vec![
            a(&[Some(1), None]),
            a(&[Some(1), Some(2)]),
            a(&[None]),
            a(&[Some(1)]),
        ];
        values.sort_by(|x, y| SortOrder::ASC.compare(&t, x, y));
        assert_eq!(
            values,
            [
                a(&[Some(1)]),
                a(&[Some(1), Some(2)]),
                a(&[Some(1), None]),
                a(&[None])
            ]
        );
        // And DESC gives [1,2], [1,NULL], [1], [NULL]: the hint flips with the direction.
        values.sort_by(|x, y| SortOrder::DESC.compare(&t, x, y));
        assert_eq!(
            values,
            [
                a(&[Some(1), Some(2)]),
                a(&[Some(1), None]),
                a(&[Some(1)]),
                a(&[None])
            ]
        );
    }

    #[test]
    fn variants_compare_by_discriminator_then_value() {
        let t = ty("Variant(Array(UInt8), String, UInt64)");
        let v = |d: u8, value: Value| Value::Variant(Box::new((d, value)));
        assert_eq!(
            cmp(&t, &v(1, Value::string("z")), &v(2, Value::UInt64(0))),
            Less
        );
        assert_eq!(
            cmp(&t, &v(2, Value::UInt64(5)), &v(2, Value::UInt64(7))),
            Less
        );
        assert_eq!(
            cmp(&t, &Value::Null, &v(0, Value::Array(Box::new([])))),
            Greater
        );
    }

    #[test]
    fn dynamic_values_compare_by_type_name_then_value() {
        let t = ty("Dynamic");
        let d = |t: &str, value: Value| Value::Dynamic(Box::new((ty(t), value)));
        // The engine: Bool < Date < String < UInt8 < NULL.
        let mut values = [
            d("UInt8", Value::UInt64(0)),
            Value::Null,
            d("String", Value::string("a")),
            d("Date", Value::UInt64(18262)),
            d("Bool", Value::UInt64(1)),
            d("String", Value::string("-1")),
        ];
        values.sort_by(|x, y| SortOrder::ASC.compare(&t, x, y));
        let names: Vec<String> = values
            .iter()
            .map(|v| match v {
                Value::Dynamic(x) => x.0.to_string(),
                _ => "NULL".into(),
            })
            .collect();
        assert_eq!(names, ["Bool", "Date", "String", "String", "UInt8", "NULL"]);
        assert_eq!(values[2], d("String", Value::string("-1")));
    }

    #[test]
    fn json_compares_paths_then_values() {
        let t = ty("JSON(a Nullable(Int64))");
        let object = |paths: Vec<(&str, Value)>| {
            Value::Json(Box::new(JsonObject {
                paths: paths.into_iter().map(|(p, v)| (p.into(), v)).collect(),
            }))
        };
        let dynamic = |v: i64| Value::Dynamic(Box::new((DataType::Int64, Value::Int64(v))));
        // The engine: {"a":2} < {"a":3,"b":0} < {"a":null} < {"a":null,"b":1}.
        let mut values = vec![
            object(vec![("a", Value::Null), ("b", dynamic(1))]),
            object(vec![("a", Value::Int64(2))]),
            object(vec![("a", Value::Null)]),
            object(vec![("a", Value::Int64(3)), ("b", dynamic(0))]),
        ];
        let expected = [
            values[1].clone(),
            values[3].clone(),
            values[2].clone(),
            values[0].clone(),
        ];
        values.sort_by(|x, y| SortOrder::ASC.compare(&t, x, y));
        assert_eq!(values, expected);
        // A NULL dynamic path is absent.
        let untyped = ty("JSON");
        assert_eq!(
            cmp(&untyped, &object(vec![("x", Value::Null)]), &object(vec![])),
            Equal
        );
    }

    #[test]
    fn geometry_and_states_order_totally() {
        let t = ty("Geometry");
        let point = |x: f64| Value::Tuple(Box::new([Value::Float64(x), Value::Float64(0.0)]));
        let member = |d: u8, v: Value| Value::Variant(Box::new((d, v)));
        // LineString (0) sorts before Point (3), whatever the coordinates.
        assert_eq!(
            cmp(
                &t,
                &member(0, Value::Array(Box::new([point(9.0)]))),
                &member(3, point(1.0))
            ),
            Less
        );
        assert_eq!(
            cmp(&t, &member(3, point(1.0)), &member(3, point(2.0))),
            Less
        );
        let states = ty("AggregateFunction(sum, UInt64)");
        assert_eq!(
            cmp(
                &states,
                &Value::AggState(Box::new([1])),
                &Value::AggState(Box::new([1, 0]))
            ),
            Less
        );
    }

    #[test]
    fn mismatched_variants_still_order() {
        assert_eq!(
            cmp(&DataType::UInt8, &Value::UInt64(5), &Value::Int64(1)),
            Less
        );
        assert_eq!(
            cmp(&DataType::UInt8, &Value::Int64(1), &Value::UInt64(5)),
            Greater
        );
    }
}
