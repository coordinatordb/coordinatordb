/*!
 * Subcolumns: the parts of a value that the engine names after a dot, resolved against
 * the value's type once and then read from each value.
 *
 * A [`Subcolumn`] is the plan for one dotted name such as `a.size0`, `n.null`,
 * `m.keys`, `t.x`, `v.UInt8`, `d.Int64`, or the JSON paths `j.a.b`, `j.a.:Int64`, and
 * `j.^a`: [`Subcolumn::resolve`] checks the name against the type and gives the
 * subcolumn's type, and [`Subcolumn::extract`] reads it from a value without looking at
 * a type again.
 *
 * Supported subcolumn names:
 *
 * - `null` of a `Nullable(T)`: `UInt8`, 1 for NULL. Any other subcolumn of `T` is
 *   `Nullable` here too (`Nullable(String)`'s `size` is `Nullable(UInt64)`).
 * - `sizeN` of an array or a map: `UInt64`, its number of elements, where `N` counts
 *   the arrays and maps around it (an `Array(Array(T))` has `size0` and `size1`).
 * - `keys` and `values` of a `Map(K, V)`: `Array(K)` and `Array(V)`.
 * - `size` of a `String`: `UInt64`, its length in bytes.
 * - An element of a `Tuple`, by name or by position from 1.
 * - A member of a `Variant` by its type name (`` v.`Array(UInt8)` ``), and a type a
 *   `Dynamic` may hold (`d.Int64`): the value when it is of that type, otherwise NULL,
 *   or the type's default for a type that cannot be inside `Nullable`.
 * - A path of a `JSON`: a declared path has its declared type, any other path is
 *   `Dynamic`; `.:T` reads only the values of type `T` at a path that is not declared,
 *   and `.^p` is the sub-object under `p`, itself a `JSON`.
 *
 * A subcolumn of an array element is an array of the element's subcolumns
 * (`Array(Nullable(UInt8))`'s `null` is `Array(UInt8)`), and every subcolumn has its
 * own subcolumns (`t.y.size0`, `v.UInt8.null`, `j.a.:Int64.null`).
 *
 * A [`JsonElement`] is the other way the engine reads a JSON path, the element of a JSON
 * expression rather than of a column (`tuple_element(j, 'a')`, `CAST(... AS JSON).a`): a
 * path that holds no value but has paths under it is the sub-object there.
 */

use std::sync::Arc;

use crate::datatype::is_path_prefix;
use crate::{DataType, JsonDef, JsonObject, Value};

/**
 * One step of a subcolumn name as written after a value: `.name`, `.N`, `.:T`, or
 * `.^name`. A type name after `.:` is already parsed; a `Variant` member or a
 * `Dynamic` type is written as a name and parsed while resolving.
 */
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SubcolumnPart<'a> {
    /** `.name`: a named subcolumn, a tuple element, a member type, or a JSON path part. */
    Name(&'a str),
    /** `.N`: the tuple element at position `N`, counting from 1, or the JSON path part `N`. */
    Index(u64),
    /** `.:T`: the values of type `T` at a JSON path. */
    Typed(&'a DataType),
    /** `.^name`: the JSON sub-object under the path that begins with `name`. */
    SubObject(&'a str),
}

/**
 * A subcolumn resolved against a type: its type and the steps that read it from a
 * value of that type.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{DataType, Subcolumn, SubcolumnPart, Value};
 *
 * let ty = DataType::from_name("Array(Nullable(String))").unwrap();
 * let null = Subcolumn::resolve(&ty, &[SubcolumnPart::Name("null")]).unwrap();
 * assert_eq!(null.data_type().to_string(), "Array(UInt8)");
 *
 * let value = Value::Array(Box::new([Value::string("a"), Value::Null]));
 * assert_eq!(null.extract(value), Value::Array(Box::new([Value::UInt64(0), Value::UInt64(1)])));
 *
 * assert!(Subcolumn::resolve(&ty, &[SubcolumnPart::Name("size1")]).is_none());
 * ```
 */
#[derive(Debug, Clone, PartialEq)]
pub struct Subcolumn {
    ty: DataType,
    steps: Box<[Step]>,
}

/** One read of a [`Subcolumn`], applied to the result of the one before it. */
#[derive(Debug, Clone, PartialEq)]
enum Step {
    /** 1 for NULL, else 0. */
    IsNull,
    /** The number of elements of an array or a map. */
    Size,
    /** The length of a string in bytes. */
    StringSize,
    /** The number of distinct elements in a `Bitmap`. */
    BitmapCardinality,
    /** The keys of a map, as an array. */
    Keys,
    /** The values of a map, as an array. */
    Values,
    /** The tuple element at this 0-based position. */
    Element(usize),
    /** The steps applied to each element of an array. */
    Each(Box<[Step]>),
    /** The steps applied to a value that is not NULL; a NULL gives `default`. */
    OrNull { steps: Box<[Step]>, default: Value },
    /** The value of the `Variant` member with this discriminator, else `default`. */
    Member { discriminator: u8, default: Value },
    /** The value a `Dynamic` holds when it holds type `ty`, else `default`. */
    DynamicAs { ty: DataType, default: Value },
    /** The value at a JSON path, or `default` when the object has no value there. */
    JsonPath { path: Box<str>, default: Value },
    /** The value of type `ty` at an undeclared JSON path, else `default`. */
    JsonPathAs {
        path: Box<str>,
        ty: DataType,
        default: Value,
    },
    /** The paths under the JSON path prefix, with the prefix and its dot removed. */
    JsonSubObject {
        prefix: Box<str>,
        typed_defaults: Box<[(Box<str>, Value)]>,
    },
}

impl Subcolumn {
    /**
     * Resolve the subcolumn `parts` of a value of type `ty`.
     *
     * # Arguments
     *
     * * `ty` - The type of the value the name is written after.
     * * `parts` - The steps of the name, at least one.
     *
     * # Returns
     *
     * The subcolumn, or `None` when `ty` has no subcolumn of that name (`lc.size` of a
     * `LowCardinality(String)`, `m.size1` of a `Map` of scalars, `v.UInt8` of a
     * `Variant` without that member, `.:T` at a declared path of another type).
     *
     * # Examples
     *
     * ```
     * use coordinator_types::{DataType, Subcolumn, SubcolumnPart::Name};
     *
     * let ty = DataType::from_name("Map(String, Array(UInt8))").unwrap();
     * let sizes = Subcolumn::resolve(&ty, &[Name("values"), Name("size1")]).unwrap();
     * assert_eq!(sizes.data_type().to_string(), "Array(UInt64)");
     * assert!(Subcolumn::resolve(&ty, &[Name("size1")]).is_none());
     * ```
     */
    pub fn resolve(ty: &DataType, parts: &[SubcolumnPart<'_>]) -> Option<Subcolumn> {
        let (ty, steps) = resolve_in(ty, parts, 0)?;
        Some(Subcolumn {
            ty,
            steps: steps.into_boxed_slice(),
        })
    }

    /** The type of the subcolumn. */
    pub fn data_type(&self) -> &DataType {
        &self.ty
    }

    /**
     * If this subcolumn reads a single JSON leaf path (`j.a.b` or `j.a.b.:T`), returns
     * `(path, Some(ty))` for typed extraction `.:T` (when missing values yield `NULL`) or
     * `(path, None)` for a declared/untyped JSON path.
     */
    pub fn json_leaf_path(&self) -> Option<(&str, Option<&DataType>)> {
        match self.steps.as_ref() {
            [Step::JsonPath { path, .. }] => Some((path.as_ref(), None)),
            [
                Step::JsonPathAs {
                    path,
                    ty,
                    default: Value::Null,
                },
            ] => Some((path.as_ref(), Some(ty))),
            _ => None,
        }
    }

    /**
     * Read the subcolumn from `value`, a value of the type it was resolved against.
     *
     * # Returns
     *
     * The subcolumn's value, of [`Subcolumn::data_type`].
     */
    pub fn extract(&self, value: Value) -> Value {
        apply(&self.steps, value)
    }
}

/**
 * The type and the steps of the subcolumn `parts` of a `ty`, where `level` is the
 * number of arrays and maps around `ty`, which names their sizes.
 */
fn resolve_in(
    ty: &DataType,
    parts: &[SubcolumnPart<'_>],
    level: u32,
) -> Option<(DataType, Vec<Step>)> {
    use SubcolumnPart::Name;

    let (first, rest) = parts.split_first()?;
    match ty {
        DataType::Geo(_) | DataType::SimpleAggregateFunction(_) | DataType::Nested(_) => {
            resolve_in(&ty.storage_type(), parts, level)
        }
        DataType::Nullable(inner) => {
            if *first == Name("null") && rest.is_empty() {
                return Some((DataType::UInt8, vec![Step::IsNull]));
            }
            let (t, steps) = resolve_in(inner, parts, level)?;
            let t = t.make_nullable();
            let default = t.default_value();
            Some((
                t,
                vec![Step::OrNull {
                    steps: steps.into_boxed_slice(),
                    default,
                }],
            ))
        }
        DataType::Array(element) => {
            if rest.is_empty() && is_size(first, level) {
                return Some((DataType::UInt64, vec![Step::Size]));
            }
            let (t, steps) = resolve_in(element, parts, level + 1)?;
            Some((
                DataType::array(t),
                vec![Step::Each(steps.into_boxed_slice())],
            ))
        }
        DataType::Map(def) => {
            if rest.is_empty() && is_size(first, level) {
                return Some((DataType::UInt64, vec![Step::Size]));
            }
            let (part, step) = match first {
                Name("keys") => (&def.key, Step::Keys),
                Name("values") => (&def.value, Step::Values),
                _ => return None,
            };
            if rest.is_empty() {
                return Some((DataType::array(part.clone()), vec![step]));
            }
            let (t, steps) = resolve_in(part, rest, level + 1)?;
            Some((
                DataType::array(t),
                vec![step, Step::Each(steps.into_boxed_slice())],
            ))
        }
        DataType::Tuple(def) => {
            let (i, rest) = tuple_element(def, parts)?;
            let element = &def.elements[i];
            if rest.is_empty() {
                return Some((element.clone(), vec![Step::Element(i)]));
            }
            let (t, mut steps) = resolve_in(element, rest, level)?;
            steps.insert(0, Step::Element(i));
            Some((t, steps))
        }
        DataType::String if *first == Name("size") && rest.is_empty() => {
            Some((DataType::UInt64, vec![Step::StringSize]))
        }
        DataType::Bitmap if *first == Name("cardinality") && rest.is_empty() => {
            Some((DataType::UInt64, vec![Step::BitmapCardinality]))
        }
        DataType::Variant(def) => {
            let Name(name) = first else { return None };
            let member = DataType::from_name(name).ok()?;
            let discriminator = def.discriminator(&member)?;
            let t = member.make_nullable_safe();
            let default = t.default_value();
            then(
                t,
                Step::Member {
                    discriminator,
                    default,
                },
                rest,
                level,
            )
        }
        DataType::Dynamic { .. } => {
            let Name(name) = first else { return None };
            let held = DataType::from_name(name).ok()?;
            let t = held.make_nullable_safe();
            let default = t.default_value();
            then(t, Step::DynamicAs { ty: held, default }, rest, level)
        }
        DataType::Json(def) => resolve_json(def, parts, level),
        _ => None,
    }
}

/** `step`, giving a `t`, followed by the subcolumn `rest` of `t` when there is one. */
fn then(
    t: DataType,
    step: Step,
    rest: &[SubcolumnPart<'_>],
    level: u32,
) -> Option<(DataType, Vec<Step>)> {
    if rest.is_empty() {
        return Some((t, vec![step]));
    }
    let (t, mut steps) = resolve_in(&t, rest, level)?;
    steps.insert(0, step);
    Some((t, steps))
}

/** Whether `part` is `size{level}`. */
fn is_size(part: &SubcolumnPart<'_>, level: u32) -> bool {
    matches!(part, SubcolumnPart::Name(name) if name.strip_prefix("size").is_some_and(|n| n == level.to_string()))
}

/**
 * The tuple element the name begins with and the rest of the name: a position from
 * 1, or an element name, which may span several parts when it contains dots
 * (`` Tuple(`a.b` UInt8) ``'s `t.a.b`). The shortest matching name wins.
 */
fn tuple_element<'p, 'a>(
    def: &crate::TupleDef,
    parts: &'p [SubcolumnPart<'a>],
) -> Option<(usize, &'p [SubcolumnPart<'a>])> {
    if let SubcolumnPart::Index(n) = parts[0] {
        let i = usize::try_from(n).ok()?.checked_sub(1)?;
        return (i < def.elements.len()).then_some((i, &parts[1..]));
    }
    let mut name = String::new();
    for (k, part) in parts.iter().enumerate() {
        let SubcolumnPart::Name(n) = part else {
            return None;
        };
        if k > 0 {
            name.push('.');
        }
        name.push_str(n);
        if let Some(i) = def.position(&name) {
            return Some((i, &parts[k + 1..]));
        }
    }
    None
}

/**
 * The subcolumn `parts` of a `JSON` with declaration `def`.
 *
 * `.^p.q` is the sub-object under `p.q`. Otherwise the leading names are a path: before
 * `.:T`, the path's values of type `T` (a declared path only answers its own type);
 * alone, the longest declared path they begin with, followed by one of its subcolumns
 * (`j.a.size0` of a declared `a Array(UInt8)`), or else the whole path as a `Dynamic`
 * (`j.c.null` of a declared `c UInt8` is the path `c.null`).
 */
fn resolve_json(
    def: &Arc<JsonDef>,
    parts: &[SubcolumnPart<'_>],
    level: u32,
) -> Option<(DataType, Vec<Step>)> {
    if let SubcolumnPart::SubObject(first) = parts[0] {
        let mut prefix = first.to_string();
        for part in &parts[1..] {
            prefix.push('.');
            path_part(part, &mut prefix)?;
        }
        let sub_def = sub_object_def(def, &prefix);
        let typed_defaults = sub_def
            .typed_paths
            .iter()
            .map(|(path, ty)| (path.clone(), ty.default_value()))
            .collect();
        let ty = DataType::Json(Arc::new(sub_def));
        return Some((
            ty,
            vec![Step::JsonSubObject {
                prefix: prefix.into(),
                typed_defaults,
            }],
        ));
    }
    let names = parts
        .iter()
        .position(|p| matches!(p, SubcolumnPart::Typed(_) | SubcolumnPart::SubObject(_)))
        .unwrap_or(parts.len());
    if names == 0 {
        return None;
    }
    let path_of = |k: usize| -> Option<String> {
        let mut path = String::new();
        for (i, part) in parts[..k].iter().enumerate() {
            if i > 0 {
                path.push('.');
            }
            path_part(part, &mut path)?;
        }
        Some(path)
    };
    match parts.get(names) {
        Some(SubcolumnPart::Typed(t)) => {
            let path = path_of(names)?;
            let rest = &parts[names + 1..];
            match declared_type(def, &path) {
                Some(declared) if declared == *t => then(
                    declared.clone(),
                    Step::JsonPath {
                        path: path.into(),
                        default: declared.default_value(),
                    },
                    rest,
                    level,
                ),
                Some(_) => None,
                None => {
                    let held = (*t).clone();
                    let t = held.make_nullable_safe();
                    let default = t.default_value();
                    then(
                        t,
                        Step::JsonPathAs {
                            path: path.into(),
                            ty: held,
                            default,
                        },
                        rest,
                        level,
                    )
                }
            }
        }
        Some(_) => None,
        None => {
            for k in (1..=names).rev() {
                let path = path_of(k)?;
                let Some(declared) = declared_type(def, &path) else {
                    continue;
                };
                if let Some(found) = then(
                    declared.clone(),
                    Step::JsonPath {
                        path: path.into(),
                        default: declared.default_value(),
                    },
                    &parts[k..],
                    level,
                ) {
                    return Some(found);
                }
            }
            let ty = DataType::Dynamic {
                max_types: def.max_dynamic_types,
            };
            Some((
                ty,
                vec![Step::JsonPath {
                    path: path_of(names)?.into(),
                    default: Value::Null,
                }],
            ))
        }
    }
}

/** Append the JSON path part `part` to `path`; `None` for a part that is no name. */
fn path_part(part: &SubcolumnPart<'_>, path: &mut String) -> Option<()> {
    match part {
        SubcolumnPart::Name(n) => path.push_str(n),
        SubcolumnPart::Index(n) => path.push_str(&n.to_string()),
        SubcolumnPart::Typed(_) | SubcolumnPart::SubObject(_) => return None,
    }
    Some(())
}

/** The declared type of the JSON path `path`. */
fn declared_type<'d>(def: &'d JsonDef, path: &str) -> Option<&'d DataType> {
    let i = def
        .typed_paths
        .binary_search_by(|(p, _)| p.as_ref().cmp(path))
        .ok()?;
    Some(&def.typed_paths[i].1)
}

/**
 * The declaration of the sub-object under `prefix`: the same limits, the declared
 * paths under it without the prefix, and the same skips, which the engine keeps as
 * they are.
 */
fn sub_object_def(def: &JsonDef, prefix: &str) -> JsonDef {
    let typed_paths = def
        .typed_paths
        .iter()
        .filter_map(|(path, t)| sub_path(path, prefix).map(|p| (Box::from(p), t.clone())))
        .collect();
    JsonDef {
        max_dynamic_paths: def.max_dynamic_paths,
        max_dynamic_types: def.max_dynamic_types,
        typed_paths,
        skip_paths: def.skip_paths.clone(),
        skip_regexps: def.skip_regexps.clone(),
    }
}

/** `path` without `prefix` and the dot after it, when `path` is under `prefix`. */
fn sub_path<'p>(path: &'p str, prefix: &str) -> Option<&'p str> {
    if path.len() > prefix.len() && is_path_prefix(prefix, path) {
        Some(&path[prefix.len() + 1..])
    } else {
        None
    }
}

/**
 * `tuple_element(j, 'path')` of a `JSON` value, resolved against the type once. A
 * declared path is its value, of the declared type. Any other path is `Dynamic`: its
 * value when the path holds one, else the sub-object under the path, a `JSON` inside
 * the `Dynamic`, when any path is under it, else NULL. The sub-object's type keeps the
 * limits and skips, and carries declared paths relative to the selected path.
 * A column's `j.a` is a [`Subcolumn`] instead, which gives NULL there.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{read_text, write_text, DataType, JsonElement, TextStyle};
 *
 * let ty = DataType::from_name("JSON").unwrap();
 * let DataType::Json(def) = &ty else { unreachable!() };
 * let j = read_text(&ty, br#"{"a":{"b":1,"c":"x"}}"#).unwrap();
 * let element = JsonElement::new(def, "a");
 * assert_eq!(element.data_type().to_string(), "Dynamic");
 *
 * let mut text = Vec::new();
 * write_text(element.data_type(), &element.extract(&j), TextStyle::Plain, &mut text);
 * assert_eq!(text, br#"{"b":1,"c":"x"}"#);
 * assert!(JsonElement::new(def, "z").extract(&j).is_null());
 * ```
 */
#[derive(Debug, Clone, PartialEq)]
pub struct JsonElement {
    path: Box<str>,
    ty: DataType,
    /** The type of the sub-object under the path; `None` for a declared path. */
    sub_object: Option<DataType>,
}

impl JsonElement {
    /** The element `path` of the values of a `JSON` declared as `def`. */
    pub fn new(def: &JsonDef, path: &str) -> JsonElement {
        match declared_type(def, path) {
            Some(declared) => JsonElement {
                path: path.into(),
                ty: declared.clone(),
                sub_object: None,
            },
            None => JsonElement {
                path: path.into(),
                ty: DataType::Dynamic {
                    max_types: def.max_dynamic_types,
                },
                sub_object: Some(DataType::Json(Arc::new(sub_object_def(def, path)))),
            },
        }
    }

    /** The type of the element. */
    pub fn data_type(&self) -> &DataType {
        &self.ty
    }

    /** The element of `value`, a value of the `JSON` type; NULL for any other value. */
    pub fn extract(&self, value: &Value) -> Value {
        let Value::Json(object) = value else {
            return Value::Null;
        };
        let found = object
            .paths
            .binary_search_by(|(p, _)| p.as_ref().cmp(&self.path));
        let Some(sub_object) = &self.sub_object else {
            return found.map_or_else(|_| self.ty.default_value(), |i| object.paths[i].1.clone());
        };
        if let Ok(i) = found {
            return object.paths[i].1.clone();
        }
        // The paths under `a` are the paths that begin with `a.`, together in the sorted
        // order from the first that is not less than `a.`.
        let lowest = format!("{}.", self.path);
        let start = object
            .paths
            .partition_point(|(p, _)| p.as_ref() < lowest.as_str());
        let paths: Box<[_]> = object.paths[start..]
            .iter()
            .map_while(|(path, v)| sub_path(path, &self.path).map(|p| (Box::from(p), v.clone())))
            .collect();
        if paths.is_empty() {
            return Value::Null;
        }
        Value::Dynamic(Box::new((
            sub_object.clone(),
            Value::Json(Box::new(JsonObject { paths })),
        )))
    }
}

/** Apply `steps` to `value` in order. */
fn apply(steps: &[Step], mut value: Value) -> Value {
    for step in steps {
        value = apply_step(step, value);
    }
    value
}

/** Apply one step; a value of an unexpected shape gives NULL. */
fn apply_step(step: &Step, value: Value) -> Value {
    match step {
        Step::IsNull => Value::UInt64(u64::from(matches!(value, Value::Null))),
        Step::Size => match value {
            Value::Array(items) => Value::UInt64(items.len() as u64),
            Value::Map(entries) => Value::UInt64(entries.len() as u64),
            _ => Value::UInt64(0),
        },
        Step::StringSize => match value {
            Value::String(bytes) => Value::UInt64(bytes.len() as u64),
            _ => Value::UInt64(0),
        },
        Step::BitmapCardinality => match value {
            Value::Bitmap(bm) => Value::UInt64(bm.len()),
            _ => Value::UInt64(0),
        },
        Step::Keys => match value {
            Value::Map(entries) => {
                Value::Array(entries.into_vec().into_iter().map(|(k, _)| k).collect())
            }
            _ => Value::Array(Box::new([])),
        },
        Step::Values => match value {
            Value::Map(entries) => {
                Value::Array(entries.into_vec().into_iter().map(|(_, v)| v).collect())
            }
            _ => Value::Array(Box::new([])),
        },
        Step::Element(i) => match value {
            Value::Tuple(items) => items.into_vec().swap_remove(*i),
            _ => Value::Null,
        },
        Step::Each(steps) => match value {
            Value::Array(items) => Value::Array(
                items
                    .into_vec()
                    .into_iter()
                    .map(|v| apply(steps, v))
                    .collect(),
            ),
            other => other,
        },
        Step::OrNull { steps, default } => match value {
            Value::Null => default.clone(),
            v => apply(steps, v),
        },
        Step::Member {
            discriminator,
            default,
        } => match value {
            Value::Variant(member) if member.0 == *discriminator => member.1,
            _ => default.clone(),
        },
        Step::DynamicAs { ty, default } => match value {
            Value::Dynamic(held) if held.0 == *ty => held.1,
            _ => default.clone(),
        },
        Step::JsonPath { path, default } => match value {
            Value::Json(object) => path_value(*object, path).unwrap_or_else(|| default.clone()),
            _ => default.clone(),
        },
        Step::JsonPathAs { path, ty, default } => match value {
            Value::Json(object) => match path_value(*object, path) {
                Some(Value::Dynamic(held)) if held.0 == *ty => held.1,
                _ => default.clone(),
            },
            _ => default.clone(),
        },
        Step::JsonSubObject {
            prefix,
            typed_defaults,
        } => match value {
            Value::Json(object) => {
                let mut paths: Vec<(Box<str>, Value)> = object
                    .paths
                    .into_vec()
                    .into_iter()
                    .filter_map(|(path, v)| sub_path(&path, prefix).map(|p| (Box::from(p), v)))
                    .collect();
                let mut added = false;
                for (path, default) in typed_defaults.iter() {
                    if !paths.iter().any(|(existing, _)| existing == path) {
                        paths.push((path.clone(), default.clone()));
                        added = true;
                    }
                }
                if added {
                    paths.sort_by(|a, b| a.0.cmp(&b.0));
                }
                Value::Json(Box::new(JsonObject {
                    paths: paths.into_boxed_slice(),
                }))
            }
            _ => Value::Json(Box::new(JsonObject {
                paths: typed_defaults.clone(),
            })),
        },
    }
}

/** The value at `path` of `object`, moved out of it. */
fn path_value(object: JsonObject, path: &str) -> Option<Value> {
    let i = object
        .paths
        .binary_search_by(|(p, _)| p.as_ref().cmp(path))
        .ok()?;
    Some(object.paths.into_vec().swap_remove(i).1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{TextStyle, read_text, write_text};
    use SubcolumnPart::{Index, Name, SubObject, Typed};

    fn t(name: &str) -> DataType {
        DataType::from_name(name).unwrap()
    }

    /** The type name of the subcolumn, or `-` when there is none. */
    fn type_of(ty: &str, parts: &[SubcolumnPart<'_>]) -> String {
        Subcolumn::resolve(&t(ty), parts).map_or("-".into(), |s| s.data_type().to_string())
    }

    /** The subcolumn of the value read from `text`, written as text. */
    fn read(ty: &str, text: &str, parts: &[SubcolumnPart<'_>]) -> String {
        let ty = t(ty);
        let sub = Subcolumn::resolve(&ty, parts).unwrap();
        let value = sub.extract(read_text(&ty, text.as_bytes()).unwrap());
        let mut out = Vec::new();
        write_text(sub.data_type(), &value, TextStyle::Plain, &mut out);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn subcolumn_types_follow_reference() {
        let array = t("Array(Nullable(Int64))");
        let cases: &[(&str, &[SubcolumnPart<'_>], &str)] = &[
            ("Nullable(UInt8)", &[Name("null")], "UInt8"),
            ("Nullable(String)", &[Name("size")], "Nullable(UInt64)"),
            ("Array(UInt8)", &[Name("size0")], "UInt64"),
            ("Array(Array(UInt8))", &[Name("size1")], "Array(UInt64)"),
            (
                "Array(Array(Nullable(UInt8)))",
                &[Name("null")],
                "Array(Array(UInt8))",
            ),
            ("Array(String)", &[Name("size")], "Array(UInt64)"),
            (
                "Array(Nullable(String))",
                &[Name("size")],
                "Array(Nullable(UInt64))",
            ),
            ("Map(String, UInt8)", &[Name("keys")], "Array(String)"),
            ("Map(String, UInt8)", &[Name("values")], "Array(UInt8)"),
            ("Map(String, UInt8)", &[Name("size0")], "UInt64"),
            (
                "Map(String, Nullable(Int32))",
                &[Name("values"), Name("null")],
                "Array(UInt8)",
            ),
            (
                "Map(String, Array(UInt8))",
                &[Name("values"), Name("size1")],
                "Array(UInt64)",
            ),
            (
                "Array(Map(String, UInt8))",
                &[Name("keys")],
                "Array(Array(String))",
            ),
            (
                "Array(Map(String, UInt8))",
                &[Name("size1")],
                "Array(UInt64)",
            ),
            ("Tuple(x UInt8, y Nullable(String))", &[Name("x")], "UInt8"),
            (
                "Tuple(x UInt8, y Nullable(String))",
                &[Index(2)],
                "Nullable(String)",
            ),
            (
                "Tuple(x UInt8, y Nullable(String))",
                &[Name("y"), Name("null")],
                "UInt8",
            ),
            (
                "Tuple(x UInt8, y Nullable(String))",
                &[Name("y"), Name("size")],
                "Nullable(UInt64)",
            ),
            (
                "Tuple(x Nullable(UInt8), y Array(Nullable(String)))",
                &[Name("y"), Name("size")],
                "Array(Nullable(UInt64))",
            ),
            (
                "Array(Tuple(p Nullable(UInt8), q String))",
                &[Name("p"), Name("null")],
                "Array(UInt8)",
            ),
            (
                "Array(Tuple(p Nullable(UInt8), q String))",
                &[Name("q"), Name("size")],
                "Array(UInt64)",
            ),
            (
                "Variant(UInt8, Array(UInt8))",
                &[Name("UInt8")],
                "Nullable(UInt8)",
            ),
            (
                "Variant(UInt8, Array(UInt8))",
                &[Name("Array(UInt8)")],
                "Array(UInt8)",
            ),
            (
                "Variant(UInt8, Array(UInt8))",
                &[Name("Array(UInt8)"), Name("size0")],
                "UInt64",
            ),
            (
                "Variant(UInt8, Array(UInt8))",
                &[Name("UInt8"), Name("null")],
                "UInt8",
            ),
            (
                "Variant(String, Array(UInt8))",
                &[Name("String"), Name("size")],
                "Nullable(UInt64)",
            ),
            (
                "Variant(Tuple(x UInt8), String)",
                &[Name("Tuple(x UInt8)"), Name("x")],
                "UInt8",
            ),
            (
                "Array(Variant(Array(UInt8), String))",
                &[Name("Array(UInt8)"), Name("size1")],
                "Array(UInt64)",
            ),
            (
                "Array(Variant(String, UInt8))",
                &[Name("String")],
                "Array(Nullable(String))",
            ),
            ("Dynamic", &[Name("Int64")], "Nullable(Int64)"),
            ("Dynamic", &[Name("Int64"), Name("null")], "UInt8"),
            ("Dynamic", &[Name("Nullable(Int64)")], "Nullable(Int64)"),
            (
                "Dynamic",
                &[Name("String"), Name("size")],
                "Nullable(UInt64)",
            ),
            (
                "Array(Dynamic)",
                &[Name("Array(Int64)"), Name("size1")],
                "Array(UInt64)",
            ),
            ("String", &[Name("size")], "UInt64"),
            ("Point", &[Index(1)], "Float64"),
            ("Ring", &[Index(1)], "Array(Float64)"),
            ("Ring", &[Name("size0")], "UInt64"),
            ("JSON(a UInt8)", &[Name("a")], "UInt8"),
            ("JSON(a UInt8)", &[Name("b")], "Dynamic"),
            (
                "JSON(max_dynamic_types=5)",
                &[Name("q")],
                "Dynamic(max_types=5)",
            ),
            ("JSON(a UInt8)", &[Name("a"), Name("null")], "Dynamic"),
            (
                "JSON(a Array(UInt8), b Nullable(UInt8), c Tuple(x UInt8))",
                &[Name("a"), Name("size0")],
                "UInt64",
            ),
            (
                "JSON(a Array(UInt8), b Nullable(UInt8), c Tuple(x UInt8))",
                &[Name("b"), Name("null")],
                "UInt8",
            ),
            (
                "JSON(a Array(UInt8), b Nullable(UInt8), c Tuple(x UInt8))",
                &[Name("c"), Name("x")],
                "UInt8",
            ),
            (
                "JSON(a Array(UInt8))",
                &[Name("d"), Name("size0")],
                "Dynamic",
            ),
            (
                "Array(JSON(a Array(UInt8)))",
                &[Name("a"), Name("size1")],
                "Array(UInt64)",
            ),
            (
                "Array(JSON(a Array(UInt8)))",
                &[Name("a"), Name("size0")],
                "Array(Dynamic)",
            ),
            (
                "JSON(`a.b` UInt8)",
                &[Name("a"), Name("b"), Typed(&DataType::UInt8)],
                "UInt8",
            ),
            (
                "JSON(`a.b` UInt8)",
                &[Name("a"), Name("b"), Typed(&DataType::Int64)],
                "-",
            ),
            (
                "JSON",
                &[Name("a"), Typed(&array)],
                "Array(Nullable(Int64))",
            ),
            ("JSON", &[Name("a"), Typed(&array), Name("size0")], "UInt64"),
            (
                "JSON",
                &[Name("a"), Name("b"), Typed(&DataType::Int64), Name("null")],
                "UInt8",
            ),
            (
                "JSON(max_dynamic_paths=10, `a.b` UInt8, c String, SKIP `a.z`)",
                &[SubObject("a")],
                "JSON(max_dynamic_paths=10, b UInt8, SKIP `a.z`)",
            ),
            ("JSON(`a.b` UInt8)", &[SubObject("a"), Name("c")], "JSON"),
            (
                "JSON(max_dynamic_types=5)",
                &[SubObject("q")],
                "JSON(max_dynamic_types=5)",
            ),
        ];
        for (ty, parts, want) in cases {
            assert_eq!(type_of(ty, parts), *want, "{ty} {parts:?}");
        }
    }

    #[test]
    fn unknown_subcolumns_resolve_to_none() {
        let cases: &[(&str, &[SubcolumnPart<'_>])] = &[
            ("LowCardinality(Nullable(String))", &[Name("null")]),
            ("LowCardinality(String)", &[Name("size")]),
            ("FixedString(2)", &[Name("size")]),
            ("Map(String, UInt8)", &[Name("size1")]),
            ("Map(String, UInt8)", &[Name("keys"), Name("size0")]),
            (
                "Map(String, Array(UInt8))",
                &[Name("values"), Name("size0")],
            ),
            ("Nullable(UInt8)", &[Name("zz")]),
            ("Nullable(UInt8)", &[Name("NULL")]),
            ("Tuple(x UInt8)", &[Name("z")]),
            ("Tuple(x UInt8)", &[Index(2)]),
            (
                "Variant(UInt8, Array(UInt8))",
                &[Name("Array(UInt8)"), Name("null")],
            ),
            ("Variant(Int64, String)", &[Name("UInt8")]),
            ("Array(Tuple(p UInt8))", &[Name("p"), Name("null")]),
            ("String", &[Name("size"), Name("zz")]),
            ("Array(Array(UInt8))", &[Name("size2")]),
            ("Array(Nullable(UInt8))", &[Name("null"), Name("null")]),
            (
                "Array(Variant(Array(UInt8), String))",
                &[Name("Array(UInt8)"), Name("size0")],
            ),
            ("Dynamic", &[Name("Foo")]),
            ("Dynamic", &[Name("Int64"), Name("zz")]),
            ("UInt8", &[Name("null")]),
        ];
        for (ty, parts) in cases {
            assert_eq!(type_of(ty, parts), "-", "{ty} {parts:?}");
        }
    }

    #[test]
    fn subcolumns_read_their_values() {
        assert_eq!(
            read("Array(String)", "['ab','c']", &[Name("size")]),
            "[2,1]"
        );
        assert_eq!(
            read(
                "Map(String, Nullable(Int32))",
                "{'k':1,'z':NULL}",
                &[Name("values"), Name("null")]
            ),
            "[0,1]"
        );
        assert_eq!(
            read(
                "Map(String, Nullable(Int32))",
                "{'k':1,'z':NULL}",
                &[Name("keys")]
            ),
            "['k','z']"
        );
        assert_eq!(
            read(
                "Array(Map(String, UInt8))",
                "[{'a':1},{'b':2,'c':3}]",
                &[Name("size1")]
            ),
            "[1,2]"
        );
        assert_eq!(
            read(
                "Array(Tuple(p Nullable(UInt8), q String))",
                "[(1,'x'),(NULL,'yy')]",
                &[Name("q"), Name("size")]
            ),
            "[1,2]"
        );
        assert_eq!(
            read(
                "Tuple(x Nullable(UInt8), y Array(Nullable(String)))",
                "(NULL,['a',NULL])",
                &[Name("y"), Name("size")]
            ),
            "[1,NULL]"
        );
        assert_eq!(read("Nullable(String)", "nn", &[Name("size")]), "2");
        let size = Subcolumn::resolve(&t("Nullable(String)"), &[Name("size")]).unwrap();
        assert_eq!(size.extract(Value::Null), Value::Null);
        let null = Subcolumn::resolve(&t("Nullable(String)"), &[Name("null")]).unwrap();
        assert_eq!(null.extract(Value::Null), Value::UInt64(1));
        assert_eq!(read("Ring", "[(1,2),(3,4)]", &[Index(1)]), "[1,3]");
        assert_eq!(
            read(
                "Variant(String, Array(UInt8))",
                "str",
                &[Name("String"), Name("size")]
            ),
            "3"
        );
        assert_eq!(
            read(
                "Variant(String, Array(UInt8))",
                "str",
                &[Name("Array(UInt8)")]
            ),
            "[]"
        );
        assert_eq!(
            read(
                "Variant(String, UInt8)",
                "str",
                &[Name("UInt8"), Name("null")]
            ),
            "1"
        );
        assert_eq!(
            read(
                "Array(Variant(String, UInt8))",
                "['s',5]",
                &[Name("String")]
            ),
            "['s',NULL]"
        );
        assert_eq!(
            read(
                "Array(Variant(String, UInt8))",
                "['s',5]",
                &[Name("UInt8"), Name("null")]
            ),
            "[1,0]"
        );
    }

    #[test]
    fn json_subcolumns_read_paths_and_sub_objects() {
        let ty = "JSON(a Array(UInt8), b Nullable(UInt8), c Tuple(x UInt8))";
        let text = r#"{"a":[1],"b":null,"c":{"x":3},"d":[1,2]}"#;
        assert_eq!(read(ty, text, &[Name("a"), Name("size0")]), "1");
        assert_eq!(read(ty, text, &[Name("b"), Name("null")]), "1");
        assert_eq!(read(ty, text, &[Name("c"), Name("x")]), "3");
        assert_eq!(read(ty, text, &[Name("c")]), "(3)");
        assert_eq!(read(ty, text, &[Name("d"), Name("size0")]), "NULL");
        assert_eq!(
            read(
                ty,
                text,
                &[
                    Name("d"),
                    Typed(&t("Array(Nullable(Int64))")),
                    Name("size0")
                ]
            ),
            "2"
        );
        assert_eq!(read(ty, text, &[SubObject("c")]), "{}");

        let ty = "JSON(`a.b` UInt8, c String, SKIP `a.z`, max_dynamic_paths=10)";
        let text = r#"{"a":{"b":5,"c":{"d":1}},"ab":1}"#;
        assert_eq!(read(ty, text, &[SubObject("a")]), r#"{"b":5,"c":{"d":1}}"#);
        assert_eq!(read(ty, text, &[SubObject("a"), Name("c")]), r#"{"d":1}"#);
        assert_eq!(read(ty, text, &[Name("a")]), "NULL");
        assert_eq!(read(ty, text, &[Name("a"), Name("b")]), "5");
        assert_eq!(
            read(ty, text, &[Name("a"), Name("b"), Typed(&DataType::UInt8)]),
            "5"
        );
        assert_eq!(read(ty, text, &[Name("a"), Name("c"), Name("d")]), "1");
        assert_eq!(
            read(
                ty,
                text,
                &[Name("a"), Name("c"), Name("d"), Typed(&DataType::Int64)]
            ),
            "1"
        );
        assert_eq!(
            read(
                ty,
                text,
                &[Name("a"), Name("c"), Name("d"), Typed(&DataType::String)]
            ),
            "NULL"
        );
        assert_eq!(
            read(
                ty,
                text,
                &[
                    Name("a"),
                    Name("c"),
                    Name("d"),
                    Typed(&DataType::Int64),
                    Name("null")
                ]
            ),
            "0"
        );
        assert_eq!(read(ty, text, &[Name("a"), Name("b"), Name("c")]), "NULL");
    }

    #[test]
    fn declared_json_paths_fall_back_to_typed_defaults_when_missing() {
        let ty = t("JSON(`a.b` UInt8, c String)");
        let empty = Value::Json(Box::default());

        let path = Subcolumn::resolve(&ty, &[Name("a"), Name("b")]).unwrap();
        assert_eq!(path.data_type(), &DataType::UInt8);
        assert_eq!(path.extract(empty.clone()), Value::UInt64(0));

        let typed = Subcolumn::resolve(&ty, &[Name("c"), Typed(&DataType::String)]).unwrap();
        assert_eq!(typed.data_type(), &DataType::String);
        assert_eq!(typed.extract(empty.clone()), Value::string(""));

        let sub = Subcolumn::resolve(&ty, &[SubObject("a")]).unwrap();
        assert_eq!(
            sub.extract(empty),
            Value::Json(Box::new(JsonObject {
                paths: Box::new([("b".into(), Value::UInt64(0))]),
            }))
        );

        let undeclared = Subcolumn::resolve(&ty, &[Name("missing")]).unwrap();
        assert_eq!(undeclared.extract(Value::Json(Box::default())), Value::Null);
    }
}
