/*!
 * Reading a `JSON` value from its text, as the engine reads `CAST(String AS JSON)`.
 *
 * The text must be one JSON object (or `null`, the empty object), strict RFC 8259 (see
 * [`parse`](parse::parse)). Its members become paths: a nested object's members are
 * paths under the object's, joined by `.`, and a key holding a `.` is a path of
 * several parts (`{"a.b": 1}` is the path `a.b`, as `{"a": {"b": 1}}` is).
 *
 * - A path the type skips (`SKIP a` skips `a` and every path under it, `SKIP REGEXP`
 *   every path, or object on the way to one, the pattern matches part of) is dropped.
 * - A typed path (`JSON(a UInt8)`) reads its element as its type ([`extract`]); one the
 *   text lacks has its type's default value. An object at a typed path is the path's
 *   value, unless typed paths lie under it, in which case it is traversed.
 * - Any other path holds a `Dynamic` value of the element's inferred type ([`infer`]);
 *   `null` and empty objects make no path.
 * - The same path twice, or the same object twice, is an error (the engine's
 *   `type_json_skip_duplicated_paths` is off).
 *
 * `max_dynamic_paths` and `max_dynamic_types` limit how the engine stores the dynamic
 * part, not which paths a value has, so they do not change what is read.
 */

mod extract;
mod infer;
mod parse;

use std::collections::HashSet;

use crate::datatype::is_path_prefix;
use crate::text::QUOTED_TEXT_LIMIT;
use crate::{DataType, Error, ErrorCode, JsonDef, JsonObject, Result, Value};

use extract::extract;
use infer::{dynamic_value, path_type};
use parse::{MAX_DEPTH, Node, ParseFail, node_text, parse};

pub use parse::{Node as JsonNode, ParseFail as JsonParseFail};

/**
 * Read all of `text` as a `JSON` value of `def` (see the module documentation).
 *
 * # Errors
 *
 * `INCORRECT_DATA` when `text` is not one JSON object or `null`, nests deeper than
 * 1000 levels, has a path twice, or has an element a typed path does not take (the
 * message names the path); `DECIMAL_OVERFLOW` for a number out of a typed `Decimal`'s
 * or `DateTime64`'s range.
 *
 * # Examples
 *
 * ```ignore
 * let def = JsonDef::default();
 * let object = read_json(&def, br#"{"a": {"b": 1}, "c": null}"#).unwrap();
 * assert_eq!(object.paths.len(), 1); // a.b
 * ```
 */
pub(crate) fn read_json(def: &JsonDef, text: &[u8]) -> Result<JsonObject> {
    let node = match parse(text) {
        Ok(node) => node,
        Err(ParseFail::Syntax) => {
            let shown = &text[..text.len().min(QUOTED_TEXT_LIMIT)];
            let ellipsis = if shown.len() < text.len() { "..." } else { "" };
            return Err(Error::new(
                ErrorCode::IncorrectData,
                format!(
                    "Cannot parse JSON object here: {}{ellipsis}",
                    String::from_utf8_lossy(shown)
                ),
            ));
        }
        Err(ParseFail::TooDeep) => {
            return Err(Error::new(
                ErrorCode::IncorrectData,
                format!(
                    "Cannot insert data into JSON column: Maximum JSON depth ({MAX_DEPTH}) exceeded"
                ),
            ));
        }
    };
    let result = match &node {
        Node::Null => read_object(def, &[]),
        Node::Object(members) => read_object(def, members),
        other => Err(Error::new(
            ErrorCode::IncorrectData,
            format!(
                "Cannot read JSON object from JSON element: {}",
                node_text(other)
            ),
        )),
    };
    result.map_err(|e| {
        if e.error_code() == ErrorCode::IncorrectData {
            e.with_context("Cannot insert data into JSON column")
        } else {
            e
        }
    })
}

/**
 * The `JSON` value of `def` an object's `members` make (see the module documentation).
 *
 * # Errors
 *
 * As [`read_json`], an error at a typed path ending in `(while reading path p)`.
 */
pub(crate) fn read_object(def: &JsonDef, members: &[(String, Node)]) -> Result<JsonObject> {
    let mut reader = ObjectReader {
        def,
        typed: vec![None; def.typed_paths.len()],
        dynamic: Vec::new(),
        leaves: HashSet::new(),
        objects: HashSet::new(),
    };
    reader.members(None, members)?;
    let ObjectReader {
        typed, mut dynamic, ..
    } = reader;
    let mut paths: Vec<(Box<str>, Value)> = def
        .typed_paths
        .iter()
        .zip(typed)
        .map(|((path, ty), value)| (path.clone(), value.unwrap_or_else(|| ty.default_value())))
        .collect();
    paths.append(&mut dynamic);
    paths.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(JsonObject {
        paths: paths.into(),
    })
}

/** The paths of one object being read. */
struct ObjectReader<'a> {
    def: &'a JsonDef,
    /** The value of each typed path the text has, by its index in the type. */
    typed: Vec<Option<Value>>,
    /** The dynamic paths, each holding a `Dynamic` value. */
    dynamic: Vec<(Box<str>, Value)>,
    /** The paths of the elements read, `null` ones included. */
    leaves: HashSet<String>,
    /** The paths of the objects traversed, empty ones included. */
    objects: HashSet<String>,
}

impl ObjectReader<'_> {
    /** Read the `members` of the object at `prefix` (`None` for the top object). */
    fn members(&mut self, prefix: Option<&str>, members: &[(String, Node)]) -> Result<()> {
        for (key, node) in members {
            let path = match prefix {
                Some(prefix) => format!("{prefix}.{key}"),
                None => key.clone(),
            };
            if self.skips(&path) {
                continue;
            }
            let typed = self
                .def
                .typed_paths
                .binary_search_by(|(p, _)| p.as_ref().cmp(&path))
                .ok();
            match (node, typed) {
                (Node::Object(inner), typed) if typed.is_none() || self.has_typed_under(&path) => {
                    if !self.objects.insert(path.clone()) {
                        return Err(duplicate(&path));
                    }
                    self.members(Some(&path), inner)?;
                }
                (node, typed) => {
                    if !self.leaves.insert(path.clone()) {
                        return Err(duplicate(&path));
                    }
                    if let Some(i) = typed {
                        let value =
                            extract(&self.def.typed_paths[i].1, node, false).map_err(|e| {
                                e.with_suffix(format_args!("(while reading path {path})"))
                            })?;
                        self.typed[i] = Some(value);
                    } else if let Some(ty) = path_type(node, self.def) {
                        let value = extract(&ty, node, false).map_err(|e| {
                            e.with_suffix(format_args!("(while reading path {path})"))
                        })?;
                        self.dynamic
                            .push((path.into(), Value::Dynamic(Box::new((ty, value)))));
                    }
                }
            }
        }
        Ok(())
    }

    /** Whether the type skips `path`: a `SKIP` path is it or an object it is in, or a `SKIP REGEXP` matches part of it. */
    fn skips(&self, path: &str) -> bool {
        self.def
            .skip_paths
            .iter()
            .any(|skip| is_path_prefix(skip, path))
            || self.def.skip_regexps.iter().any(|re| re.is_match(path))
    }

    /** Whether a typed path lies under the object at `path`. */
    fn has_typed_under(&self, path: &str) -> bool {
        // `typed_paths` is sorted in byte order, where characters such as `-` (0x2D)
        // sort before `.` (0x2E). Seek the first entry >= `"{path}."` so sibling keys
        // like `a-x` cannot hide a typed child `a.b`.
        let start =
            self.def
                .typed_paths
                .partition_point(|(p, _)| match p.as_bytes().get(..path.len()) {
                    Some(head) if head == path.as_bytes() => {
                        p.as_bytes().get(path.len()).is_none_or(|&b| b < b'.')
                    }
                    _ => p.as_ref() < path,
                });
        self.def.typed_paths[start..]
            .first()
            .is_some_and(|(p, _)| is_path_prefix(path, p))
    }
}

/** The error of a path read twice. */
fn duplicate(path: &str) -> Error {
    Error::new(
        ErrorCode::IncorrectData,
        format!("Duplicate path found during parsing JSON object: {path}"),
    )
}

/** Parse one complete JSON document for the built-in JSON function family. */
pub fn parse_json(text: &[u8]) -> std::result::Result<JsonNode, JsonParseFail> {
    parse(text)
}

/** Validate one complete JSON document without retaining its tree. */
pub fn json_valid(text: &[u8]) -> bool {
    parse::valid(text)
}

/** Append a parsed element's compact JSON representation. */
pub fn write_json_node(node: &JsonNode, out: &mut Vec<u8>) {
    parse::write_node(node, out);
}

/** Return a parsed element's compact JSON representation. */
pub fn json_node_text(node: &JsonNode) -> String {
    node_text(node)
}

/** Read a parsed element as a value of a declared data type. */
pub fn extract_json(ty: &DataType, node: &JsonNode) -> Result<Value> {
    extract(ty, node, false)
}

/** Infer a parsed element's dynamic type and value. */
pub fn dynamic_json(node: &JsonNode) -> Value {
    dynamic_value(node)
}

/** Number of elements in a strict JSON root array; malformed and non-array inputs return None. */
pub fn json_array_length(text: &[u8]) -> Option<u64> {
    parse::array_length(text)
}

/** Number of top-level items in a strict JSON root array or object, or `0` otherwise. */
pub fn json_container_length(text: &[u8]) -> u64 {
    parse::container_length(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DataType, TextStyle, write_text};

    fn read(ty: &str, json: &str) -> std::result::Result<String, String> {
        let ty = DataType::from_name(ty).unwrap();
        let DataType::Json(def) = &ty else {
            panic!("{ty} is not JSON")
        };
        match read_json(def, json.as_bytes()) {
            Ok(object) => {
                let mut out = Vec::new();
                write_text(
                    &ty,
                    &Value::Json(Box::new(object)),
                    TextStyle::Plain,
                    &mut out,
                );
                Ok(String::from_utf8(out).unwrap())
            }
            Err(e) => Err(format!("{}: {}", e.error_code().name(), e.message())),
        }
    }

    #[test]
    fn paths_and_values() {
        assert_eq!(
            read(
                "JSON",
                r#" {"a":{"b":1,"c":null,"d":{}},"e":[1,2],"f":"x"} "#
            )
            .unwrap(),
            r#"{"a":{"b":1},"e":[1,2],"f":"x"}"#
        );
        assert_eq!(
            read("JSON", r#"{"a.b":1,"a":{"c":2}}"#).unwrap(),
            r#"{"a":{"b":1,"c":2}}"#
        );
        assert_eq!(read("JSON", r#"{"a.b":1}"#).unwrap(), r#"{"a":{"b":1}}"#);
        assert_eq!(
            read("JSON", r#"{"":1,"x":{"":2}}"#).unwrap(),
            r#"{"":1,"x":{"":2}}"#
        );
        assert_eq!(read("JSON", "null").unwrap(), "{}");
        assert_eq!(read("JSON", r#"{"a":{},"a":1}"#).unwrap(), r#"{"a":1}"#);
        assert_eq!(
            read("JSON", r#"{"a":1,"a":{"b":1}}"#).unwrap(),
            r#"{"a":1,"a":{"b":1}}"#
        );
    }

    #[test]
    fn errors() {
        assert_eq!(
            read("JSON", "").unwrap_err(),
            "INCORRECT_DATA: Cannot parse JSON object here: "
        );
        assert_eq!(
            read("JSON", r#"{"a":1E400}"#).unwrap_err(),
            r#"INCORRECT_DATA: Cannot parse JSON object here: {"a":1E400}"#
        );
        assert_eq!(
            read("JSON", "[1]").unwrap_err(),
            "INCORRECT_DATA: Cannot insert data into JSON column: Cannot read JSON object from JSON element: [1]"
        );
        for json in [
            r#"{"a":1,"a":2}"#,
            r#"{"a":1,"a":null}"#,
            r#"{"a":{"b":1},"a":{"c":2}}"#,
            r#"{"a":{"b":1},"a":{}}"#,
        ] {
            assert_eq!(
                read("JSON", json).unwrap_err(),
                "INCORRECT_DATA: Cannot insert data into JSON column: Duplicate path found during parsing JSON object: a",
                "{json}"
            );
        }
        assert_eq!(
            read("JSON", r#"{"a.b":1,"a":{"b":2}}"#)
                .unwrap_err()
                .rsplit(' ')
                .next(),
            Some("a.b")
        );
        assert_eq!(
            read("JSON(a UInt8)", r#"{"a":300}"#).unwrap_err(),
            "INCORRECT_DATA: Cannot insert data into JSON column: cannot convert Int64 value 300 to UInt8 (while reading path a)"
        );
        assert_eq!(
            read("JSON(a JSON(`x.y` UInt8))", r#"{"a":{"x":{"y":300}}}"#).unwrap_err(),
            "INCORRECT_DATA: Cannot insert data into JSON column: cannot convert Int64 value 300 to UInt8 (while reading path x.y) (while reading path a)"
        );
        let deep = format!("{}1{}", "{\"a\":".repeat(1000), "}".repeat(1000));
        assert_eq!(
            read("JSON", &deep).unwrap_err(),
            "INCORRECT_DATA: Cannot insert data into JSON column: Maximum JSON depth (1000) exceeded"
        );
    }

    #[test]
    fn typed_and_skipped_paths() {
        assert_eq!(
            read("JSON(a UInt8)", r#"{"x":1}"#).unwrap(),
            r#"{"a":0,"x":1}"#
        );
        assert_eq!(
            read("JSON(`a.b` UInt8)", r#"{"a":5,"x":1}"#).unwrap(),
            r#"{"a":5,"a":{"b":0},"x":1}"#
        );
        assert_eq!(
            read("JSON(a UInt8, `a.b` String)", r#"{"a":{"b":1}}"#).unwrap(),
            r#"{"a":0,"a":{"b":"1"}}"#
        );
        // Sibling keys whose next byte sorts before `.` (such as `-`) must not hide `a.b`.
        assert_eq!(
            read(
                "JSON(a UInt8, `a-x` UInt8, `a.b` String)",
                r#"{"a":{"b":1}}"#
            )
            .unwrap(),
            r#"{"a":0,"a-x":0,"a":{"b":"1"}}"#
        );
        assert_eq!(
            read(
                "JSON(a String, `a-x` UInt8, `a.b` UInt8)",
                r#"{"a":{"b":42}}"#
            )
            .unwrap(),
            r#"{"a":"","a-x":0,"a":{"b":42}}"#
        );
        assert_eq!(
            read("JSON(a String, `a-x` UInt8)", r#"{"a":{"b":42}}"#).unwrap(),
            r#"{"a":"{\"b\":42}","a-x":0}"#
        );
        assert_eq!(
            read("JSON(a String)", r#"{"a":{"b":1},"a.c":2}"#).unwrap(),
            r#"{"a":"{\"b\":1}","a":{"c":2}}"#
        );
        assert_eq!(
            read("JSON(SKIP a)", r#"{"ab":1,"a":{"b":2},"a.c":3}"#).unwrap(),
            r#"{"ab":1}"#
        );
        assert_eq!(
            read("JSON(SKIP `a.b`)", r#"{"a":{"b":{"x":1},"c":2}}"#).unwrap(),
            r#"{"a":{"c":2}}"#
        );
        assert_eq!(
            read("JSON(SKIP REGEXP '^a')", r#"{"ab":1,"b":{"a":2}}"#).unwrap(),
            r#"{"b":{"a":2}}"#
        );
        assert_eq!(
            read("JSON(SKIP REGEXP 'a')", r#"{"ab":1,"b":{"a":2}}"#).unwrap(),
            "{}"
        );
        assert_eq!(
            read(
                "JSON(SKIP REGEXP '^b$')",
                r#"{"ab":1,"b":{"a":2},"c":{"d":1}}"#
            )
            .unwrap(),
            r#"{"ab":1,"c":{"d":1}}"#
        );
        assert_eq!(
            read("JSON(SKIP REGEXP '^a$')", r#"{"a.b":1,"c":1}"#).unwrap(),
            r#"{"a":{"b":1},"c":1}"#
        );
        assert_eq!(
            read(
                "JSON(`a.b` UInt8, SKIP REGEXP '^a')",
                r#"{"a":{"b":1,"c":2}}"#
            )
            .unwrap(),
            r#"{"a":{"b":0}}"#
        );
        assert_eq!(
            read("JSON(a JSON(b String))", r#"{"a":{"b":1,"c":{"d":2}}}"#).unwrap(),
            r#"{"a":{"b":"1","c":{"d":2}}}"#
        );
        assert_eq!(
            read("JSON(a Array(JSON(x UInt8)))", r#"{"a":[{"x":1}]}"#).unwrap(),
            r#"{"a":[{"x":1}]}"#
        );
    }
}
