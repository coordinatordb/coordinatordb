/*!
 * Infer a type and value for a JSON element at a dynamic path.
 *
 * | Element | Type |
 * |---|---|
 * | an integer | `Int64`, or `UInt64` above `Int64`'s maximum (one beyond both is a string of its digits) |
 * | a number with a fraction or an exponent | `Float64` |
 * | `true`, `false` | `Bool` |
 * | a string | `Date`, `DateTime`, or `DateTime64(9)` when it holds one (see [`string_type`]), else `String` |
 * | an array | `Array` of the elements' common type, see below |
 * | an object, as an array element | `JSON` with half the parent's `max_dynamic_types` and a quarter of its `max_dynamic_paths` |
 * | an object, as a `Dynamic` value | `JSON` |
 *
 * Array elements share a type when these inference rules can join them: integers that are all
 * non-negative join `UInt64`; integers join floats as `Float64`; `Bool` joins numbers
 * as the number and strings as `String`; `Date` joins `DateTime` as `DateTime`, and
 * any date joins a string as `String`; arrays join element by element, and `null` and
 * `[]` join anything. Scalar elements are `Nullable`, and an object that joins `null`
 * is `Nullable(JSON)`. Elements that join no type make the element type `Dynamic`,
 * each element then holding its own inferred type.
 */

use std::sync::Arc;

use crate::num::parse_f64_text;
use crate::time::{DATE_MAX_DAY, days_from_civil, infer_date_time};
use crate::{DataType, JsonDef, Value};

use super::extract::extract;
use super::parse::Node;

/** What an element's type is, before the elements of an array are joined. */
#[derive(Debug, Clone, PartialEq)]
enum Shape {
    /** `null`, or an array element no other element gave a type. */
    Nothing,
    Bool,
    /** `Int64`; `negative` when some value joined in is below zero. */
    Int {
        negative: bool,
    },
    UInt,
    Float,
    String,
    Date,
    DateTime,
    DateTime64,
    Array(Box<Shape>),
    /** `JSON`; `nullable` when a `null` joined it. */
    Object {
        nullable: bool,
    },
    /** Elements that joined no type. */
    Dynamic,
}

/**
 * The type of `node` at a dynamic path of a `JSON` value of `def`, `None` for `null`
 * (a path holding `null` is no path). An object at a path is traversed, not typed, so
 * `node` is not one.
 */
pub(crate) fn path_type(node: &Node, def: &JsonDef) -> Option<DataType> {
    match shape(node) {
        Shape::Nothing => None,
        s => Some(top_type(&s, def)),
    }
}

/**
 * `node` as a `Dynamic` value: NULL for `null`, else its inferred type and its value
 * of that type, an object as a `JSON` of the default limits.
 */
pub(crate) fn dynamic_value(node: &Node) -> Value {
    let def = JsonDef::default();
    let ty = match node {
        Node::Object(_) => DataType::Json(Arc::new(def)),
        node => match path_type(node, &def) {
            Some(ty) => ty,
            None => return Value::Null,
        },
    };
    // The inferred type takes the element by construction; a failure is a bug, and the
    // element is kept as its text rather than lost.
    match extract(&ty, node, false) {
        Ok(value) => Value::Dynamic(Box::new((ty, value))),
        Err(_) => {
            debug_assert!(false, "an inferred type refused its element");
            Value::Dynamic(Box::new((
                DataType::String,
                Value::String(super::parse::node_text(node).into_bytes().into()),
            )))
        }
    }
}

/** The shape of one element. */
fn shape(node: &Node) -> Shape {
    match node {
        Node::Null => Shape::Nothing,
        Node::Bool(_) => Shape::Bool,
        Node::Int(v) => Shape::Int { negative: *v < 0 },
        Node::UInt(_) => Shape::UInt,
        Node::Float(_) => Shape::Float,
        Node::String(s) => match string_type(s) {
            Some(DataType::Date) => Shape::Date,
            Some(DataType::DateTime(_)) => Shape::DateTime,
            Some(_) => Shape::DateTime64,
            None => Shape::String,
        },
        Node::Array(items) => Shape::Array(Box::new(
            join(items.iter().map(shape).collect()).unwrap_or(Shape::Dynamic),
        )),
        Node::Object(_) => Shape::Object { nullable: false },
    }
}

/**
 * The one shape of the elements `shapes`, or `None` when they have none. The steps
 * follow the engine's order, which matters: integers become floats before `Bool`
 * becomes a number, so `[1, 1.5, true]` is all `Float64`.
 */
fn join(mut shapes: Vec<Shape>) -> Option<Shape> {
    let had_null = shapes.iter().any(|s| *s == Shape::Nothing);
    shapes.retain(|s| *s != Shape::Nothing);
    if shapes.is_empty() {
        return Some(Shape::Nothing);
    }
    if shapes.iter().any(|s| *s == Shape::Dynamic) {
        return Some(Shape::Dynamic);
    }
    if shapes.iter().all(|s| matches!(s, Shape::Array(_))) {
        let inner = shapes
            .into_iter()
            .map(|s| match s {
                Shape::Array(inner) => *inner,
                _ => unreachable!("only arrays are left"),
            })
            .collect();
        return join(inner).map(|s| Shape::Array(Box::new(s)));
    }
    if shapes.iter().all(|s| matches!(s, Shape::Object { .. })) {
        return Some(Shape::Object { nullable: had_null });
    }
    let has = |shapes: &[Shape], f: fn(&Shape) -> bool| shapes.iter().any(f);
    let int = |s: &Shape| matches!(s, Shape::Int { .. });
    // Non-negative integers join unsigned ones.
    if has(&shapes, |s| *s == Shape::UInt)
        && !has(&shapes, |s| matches!(s, Shape::Int { negative: true }))
    {
        replace(&mut shapes, int, Shape::UInt);
    }
    // Integers join floats.
    if has(&shapes, |s| *s == Shape::Float) {
        replace(
            &mut shapes,
            |s| matches!(s, Shape::Int { .. } | Shape::UInt),
            Shape::Float,
        );
    }
    // `Bool` joins numbers as the number: the shapes left are one kind of number or two
    // kinds of integer, which then stay apart.
    let number = [Shape::Float, Shape::UInt]
        .into_iter()
        .find(|n| shapes.contains(n))
        .or_else(|| shapes.iter().find(|s| int(s)).cloned());
    if let Some(number) = number {
        replace(&mut shapes, |s| *s == Shape::Bool, number);
    }
    // `Bool` joins strings as strings.
    if has(&shapes, |s| *s == Shape::String) {
        replace(&mut shapes, |s| *s == Shape::Bool, Shape::String);
    }
    // Dates join date-times, and any of them joins strings as strings.
    let date = |s: &Shape| matches!(s, Shape::Date | Shape::DateTime | Shape::DateTime64);
    if has(&shapes, |s| *s == Shape::String) {
        replace(&mut shapes, date, Shape::String);
    } else if has(&shapes, |s| *s == Shape::DateTime64) {
        replace(&mut shapes, date, Shape::DateTime64);
    } else if has(&shapes, |s| *s == Shape::DateTime) {
        replace(&mut shapes, date, Shape::DateTime);
    }
    let first = shapes[0].clone();
    let first = match first {
        Shape::Int { .. } => Shape::Int {
            negative: shapes
                .iter()
                .any(|s| matches!(s, Shape::Int { negative: true })),
        },
        s => s,
    };
    let same = |s: &Shape| match (&first, s) {
        (Shape::Int { .. }, Shape::Int { .. }) => true,
        (a, b) => a == b,
    };
    shapes.iter().all(same).then_some(first)
}

/** Replace every shape `which` matches by `with`. */
fn replace(shapes: &mut [Shape], which: impl Fn(&Shape) -> bool, with: Shape) {
    for s in shapes.iter_mut() {
        if which(s) {
            *s = with.clone();
        }
    }
}

/** The type of a path value of shape `s` (not `Nothing`) in a `JSON` of `def`. */
fn top_type(s: &Shape, def: &JsonDef) -> DataType {
    match s {
        Shape::Array(inner) => DataType::Array(Arc::new(element_type(inner, def))),
        s => scalar_type(s).unwrap_or(DataType::String),
    }
}

/** The type of the elements of shape `s` of an array in a `JSON` of `def`. */
fn element_type(s: &Shape, def: &JsonDef) -> DataType {
    match s {
        Shape::Nothing => DataType::Nullable(Arc::new(DataType::String)),
        Shape::Array(inner) => DataType::Array(Arc::new(element_type(inner, def))),
        Shape::Object { nullable } => {
            let nested = DataType::Json(Arc::new(JsonDef {
                max_dynamic_types: def.max_dynamic_types / 2,
                max_dynamic_paths: def.max_dynamic_paths / 4,
                ..JsonDef::default()
            }));
            if *nullable {
                DataType::Nullable(Arc::new(nested))
            } else {
                nested
            }
        }
        Shape::Dynamic => DataType::Dynamic {
            max_types: crate::DEFAULT_DYNAMIC_TYPES,
        },
        s => DataType::Nullable(Arc::new(scalar_type(s).unwrap_or(DataType::String))),
    }
}

/** The type of a scalar shape. */
fn scalar_type(s: &Shape) -> Option<DataType> {
    Some(match s {
        Shape::Bool => DataType::Bool,
        Shape::Int { .. } => DataType::Int64,
        Shape::UInt => DataType::UInt64,
        Shape::Float => DataType::Float64,
        Shape::String => DataType::String,
        Shape::Date => DataType::Date,
        Shape::DateTime => DataType::DateTime(None),
        Shape::DateTime64 => DataType::DateTime64(9, None),
        Shape::Nothing | Shape::Array(_) | Shape::Object { .. } | Shape::Dynamic => return None,
    })
}

/**
 * The date type a JSON string holds, as the engine infers one (`tryInferDate`, then
 * `tryInferDateTimeOrDateTime64`), or `None` for a plain string. A text of digits only,
 * or one that reads as a float, is no date. A `Date` is 8 to 10 bytes `YYYY-M-D` with
 * `-`, `/`, or `:` between the parts, from 1970-01-01 through 2149-06-06 (a day past
 * the month's end rolls over: `2020-02-30` is March 1); see
 * [`infer_date_time`] for the date-times.
 *
 * # Examples
 *
 * ```ignore
 * assert_eq!(string_type(b"2020-01-02"), Some(DataType::Date));
 * assert_eq!(string_type(b"2020-01-02 10:00:00"), Some(DataType::DateTime(None)));
 * assert_eq!(string_type(b"20200102"), None);
 * ```
 */
pub(crate) fn string_type(s: &[u8]) -> Option<DataType> {
    if s.iter().all(u8::is_ascii_digit) || parse_f64_text(s).is_some() {
        return None;
    }
    if is_date(s) {
        return Some(DataType::Date);
    }
    infer_date_time(s)
}

/** Whether `s` is a `Date` by [`string_type`]'s rule. */
fn is_date(s: &[u8]) -> bool {
    if !(8..=10).contains(&s.len()) {
        return false;
    }
    let digits = |from: usize, to: usize| -> Option<i64> {
        let part = s.get(from..to)?;
        part.iter()
            .all(u8::is_ascii_digit)
            .then(|| part.iter().fold(0, |v, &d| v * 10 + (d - b'0') as i64))
    };
    let delimiter = |i: usize| s.get(i).is_some_and(|c| matches!(c, b'-' | b'/' | b':'));
    let Some(year) = digits(0, 4) else {
        return false;
    };
    if !delimiter(4) {
        return false;
    }
    // One or two digits of month, a delimiter, one or two digits of day, the end.
    for month_len in [1, 2] {
        let Some(month) = digits(5, 5 + month_len) else {
            continue;
        };
        let at = 5 + month_len;
        if !delimiter(at) {
            continue;
        }
        let day_len = s.len() - at - 1;
        let Some(day) = (1..=2)
            .contains(&day_len)
            .then(|| digits(at + 1, s.len()))
            .flatten()
        else {
            continue;
        };
        if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
            return false;
        }
        let days = days_from_civil(year, month, 1) + day - 1;
        return (0..=DATE_MAX_DAY).contains(&days);
    }
    false
}

#[cfg(test)]
mod tests {
    use super::super::parse::parse;
    use super::*;

    fn type_of(json: &str) -> String {
        path_type(&parse(json.as_bytes()).unwrap(), &JsonDef::default())
            .map_or("None".into(), |t| t.to_string())
    }

    #[test]
    fn scalars() {
        assert_eq!(type_of("1"), "Int64");
        assert_eq!(type_of("-1"), "Int64");
        assert_eq!(type_of("18446744073709551615"), "UInt64");
        assert_eq!(type_of("18446744073709551616"), "String");
        assert_eq!(type_of("1.0"), "Float64");
        assert_eq!(type_of("1E2"), "Float64");
        assert_eq!(type_of("true"), "Bool");
        assert_eq!(type_of("null"), "None");
        assert_eq!(type_of("\"1\""), "String");
        assert_eq!(type_of("\"1.5\""), "String");
    }

    #[test]
    fn dates_in_strings() {
        for (text, ty) in [
            ("2020-01-02", "Date"),
            ("2020/01/02", "Date"),
            ("2020:01:02", "Date"),
            ("2020-1-2", "Date"),
            ("2020-02-30", "Date"),
            ("2149-06-06", "Date"),
            ("2149-06-07", "DateTime64(9)"),
            ("1969-12-31", "DateTime64(9)"),
            ("1900-01-01", "DateTime64(9)"),
            ("2020-01-32", "String"),
            ("2020-13-01", "String"),
            ("2020-01", "String"),
            ("Jan 1", "String"),
            ("12:00", "String"),
            ("1.2.2020", "String"),
            ("2020.01.01", "String"),
            ("2020 01 01", "String"),
            ("2020_01_01", "String"),
            ("20200102T100000", "String"),
            ("0000-01-01 00:00:00", "String"),
            ("2020-02-30 10:00:00", "String"),
            ("2020-01-02 100000", "String"),
            ("2020-01-02T10:00:00Z", "DateTime"),
            ("2020-01-02 10:00:00+03:00", "DateTime"),
            ("Jan 1 2020 10:00", "DateTime"),
            ("2020-1-2 1:2:3", "DateTime"),
            ("20-01-01", "DateTime"),
            ("01/02/2020", "DateTime"),
            (" 2020-01-02", "DateTime"),
            ("Thu, 02 Jan 2020 10:00:00 GMT", "DateTime"),
            ("2020-01-02 10:00:00 PM", "DateTime"),
            ("2020-01-02 25:00:00", "DateTime"),
            ("2106-02-07 06:28:15", "DateTime"),
            ("2106-02-07 06:28:16", "DateTime64(9)"),
            ("2020-01-02 10:00:00.", "DateTime64(9)"),
            ("2020-01-02T10:00:00.123Z", "DateTime64(9)"),
        ] {
            assert_eq!(type_of(&format!("\"{text}\"")), ty, "{text}");
        }
    }

    #[test]
    fn arrays_join_their_elements() {
        for (json, ty) in [
            ("[]", "Array(Nullable(String))"),
            ("[null,null]", "Array(Nullable(String))"),
            ("[1,2]", "Array(Nullable(Int64))"),
            ("[-1,18446744073709551615]", "Array(Dynamic)"),
            ("[1,18446744073709551615]", "Array(Nullable(UInt64))"),
            ("[-1,18446744073709551615,1.5]", "Array(Nullable(Float64))"),
            ("[true,18446744073709551615]", "Array(Nullable(UInt64))"),
            ("[1,1.5,true]", "Array(Nullable(Float64))"),
            ("[true,\"x\"]", "Array(Nullable(String))"),
            ("[true,1,\"x\"]", "Array(Dynamic)"),
            ("[\"x\",true,1]", "Array(Dynamic)"),
            ("[1,\"x\"]", "Array(Dynamic)"),
            (
                "[\"2020-01-01\",\"2020-01-01 10:00:00\"]",
                "Array(Nullable(DateTime))",
            ),
            (
                "[\"2020-01-01 10:00:00.5\",\"2020-01-01\"]",
                "Array(Nullable(DateTime64(9)))",
            ),
            ("[\"2020-01-01\",\"x\"]", "Array(Nullable(String))"),
            ("[1,1.5,\"2020-01-01\"]", "Array(Dynamic)"),
            ("[[1],[2.5]]", "Array(Array(Nullable(Float64)))"),
            ("[[1],[\"x\"]]", "Array(Dynamic)"),
            ("[[1],1]", "Array(Dynamic)"),
            ("[[1,\"x\"]]", "Array(Array(Dynamic))"),
            ("[[1,\"x\"],[2]]", "Array(Array(Dynamic))"),
            ("[[],[1]]", "Array(Array(Nullable(Int64)))"),
            ("[[],[]]", "Array(Array(Nullable(String)))"),
            ("[[1],null]", "Array(Array(Nullable(Int64)))"),
            (
                "[{\"x\":1},{\"y\":\"z\"}]",
                "Array(JSON(max_dynamic_types=16, max_dynamic_paths=256))",
            ),
            (
                "[{\"x\":1},null]",
                "Array(Nullable(JSON(max_dynamic_types=16, max_dynamic_paths=256)))",
            ),
            ("[{\"x\":1},[]]", "Array(Dynamic)"),
            (
                "[[{\"x\":1}]]",
                "Array(Array(JSON(max_dynamic_types=16, max_dynamic_paths=256)))",
            ),
            ("[18446744073709551616]", "Array(Nullable(String))"),
        ] {
            assert_eq!(type_of(json), ty, "{json}");
        }
    }

    #[test]
    fn dynamic_elements_keep_their_own_types() {
        let node = parse(br#"[{"x":1},1,null,[1,"y"],"2020-01-01"]"#).unwrap();
        let Value::Dynamic(held) = dynamic_value(&node) else {
            panic!("not a Dynamic")
        };
        let Value::Array(items) = &held.1 else {
            panic!("not an array")
        };
        let types: Vec<String> = items
            .iter()
            .map(|v| match v {
                Value::Dynamic(d) => d.0.to_string(),
                Value::Null => "None".into(),
                other => format!("{other:?}"),
            })
            .collect();
        assert_eq!(types, ["JSON", "Int64", "None", "Array(Dynamic)", "Date"]);
    }
}
