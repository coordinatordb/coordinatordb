/*!
 * Conformance battery: **the `JSON` type**.
 *
 * A `JSON` value is a set of paths, each with a value: the paths declared in the type
 * (`JSON(a.b UInt8)`) hold values of their declared types and are always present; any
 * other path holds a `Dynamic` value whose type is inferred from the text (`1` is
 * `Int64`, `"2024-01-02"` a `Date`, `[1, 2]` an `Array(Nullable(Int64))`), and is present
 * only when it is not NULL. Objects are flattened into dotted paths, `null` and empty
 * objects are dropped, `SKIP` and `SKIP REGEXP` leave paths out, and the text written
 * back nests the paths again in path order.
 *
 * Every expected value, type, and message below was read from the reference engine (26.8)
 * (reference catalog).
 */

mod conformance;
use conformance::*;

use coordinator::ErrorCode;

/** The text of the `JSON` value read from `json` as `ty`, written back. */
fn json_text(ty: &str, json: &str) -> String {
    let mut db = mem();
    let sql = format!(
        "SELECT to_string(CAST('{}' AS {ty}))",
        json.replace('\'', "''")
    );
    let qr = query(&mut db, &sql);
    String::from_utf8(qr.rows[0][0].as_bytes().expect("a string").to_vec()).unwrap()
}

#[test]
fn json_text_is_sorted_nested_and_drops_nulls_and_empty_objects() {
    assert_eq!(
        json_text("JSON", r#"{"b":2,"a":{"y":[1,2],"x":"s"},"n":null,"e":{}}"#),
        r#"{"a":{"x":"s","y":[1,2]},"b":2}"#
    );
    assert_eq!(
        json_text("JSON", r#"{"a":{"b":{"c":1}}}"#),
        r#"{"a":{"b":{"c":1}}}"#
    );
    // A dotted key is a path, as a nested object is.
    assert_eq!(json_text("JSON", r#"{"a.b":1}"#), r#"{"a":{"b":1}}"#);
    assert_eq!(json_text("JSON", "null"), "{}");
    assert_eq!(
        json_text("JSON", r#"{"a":[1,{"b":2}]}"#),
        r#"{"a":[1,{"b":2}]}"#
    );
}

#[test]
fn path_types_are_inferred_from_the_text() {
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT dynamic_type(j.a), dynamic_type(j.b), dynamic_type(j.c), dynamic_type(j.d), dynamic_type(j.e), \
         dynamic_type(j.f), dynamic_type(j.g), dynamic_type(j.h), dynamic_type(j.i) FROM (SELECT CAST('{\"a\":1,\"b\":-1,\
         \"c\":1.5,\"d\":true,\"e\":\"s\",\"f\":\"2024-01-02\",\"g\":\"2024-01-02 03:04:05\",\"h\":\"2024-01-02 03:04:05.123\",\
         \"i\":18446744073709551615}' AS JSON) AS j)",
        &[vec![
            text("Int64"),
            text("Int64"),
            text("Float64"),
            text("Bool"),
            text("String"),
            text("Date"),
            text("DateTime"),
            text("DateTime64(9)"),
            text("UInt64"),
        ]],
    );
    assert_rows(
        &mut db,
        "SELECT dynamic_type(j.a), dynamic_type(j.b), dynamic_type(j.c), dynamic_type(j.d), dynamic_type(j.e) FROM \
         (SELECT CAST('{\"a\":[1,2],\"b\":[1,\"x\"],\"c\":[1,2.5],\"d\":[[1],[2,3]],\"e\":[{\"x\":1}]}' AS JSON) AS j)",
        &[vec![
            text("Array(Nullable(Int64))"),
            text("Array(Dynamic)"),
            text("Array(Nullable(Float64))"),
            text("Array(Array(Nullable(Int64)))"),
            text("Array(JSON(max_dynamic_types=16, max_dynamic_paths=256))"),
        ]],
    );
    assert_rows(
        &mut db,
        "SELECT to_string(j.a), to_string(j.b), to_string(j.c) FROM \
         (SELECT CAST('{\"a\":[1,2],\"b\":[1,\"x\"],\"c\":[{\"x\":1},{\"y\":\"z\"}]}' AS JSON) AS j)",
        &[vec![
            text("[1,2]"),
            text("[1,'x']"),
            text(r#"['{"x":1}','{"y":"z"}']"#),
        ]],
    );
    // An integer beyond 64 bits is kept as its digits.
    assert_rows(
        &mut db,
        "SELECT dynamic_type(j.a), to_string(j.a) FROM (SELECT CAST('{\"a\":123456789012345678901234567890}' AS JSON) AS j)",
        &[vec![text("String"), text("123456789012345678901234567890")]],
    );
}

#[test]
fn declared_paths_are_read_as_their_types() {
    assert_eq!(json_text("JSON(a String)", r#"{"a":1}"#), r#"{"a":"1"}"#);
    assert_eq!(json_text("JSON(a UInt8)", r#"{"a":"5"}"#), r#"{"a":5}"#);
    assert_eq!(
        json_text("JSON(a UInt8, b Bool)", r#"{"a":true,"b":"1"}"#),
        r#"{"a":1,"b":true}"#
    );
    assert_eq!(json_text("JSON(a Int32)", r#"{"a":1.5}"#), r#"{"a":1}"#);
    // A declared path the text lacks holds its type's default.
    assert_eq!(
        json_text("JSON(c UInt8, d Nullable(String), e Array(UInt8))", "{}"),
        r#"{"c":0,"d":null,"e":[]}"#
    );
    let mut db = mem();
    assert_scalar(
        &mut db,
        "SELECT toTypeName(CAST('{}' AS JSON(max_dynamic_paths=3, a.b UInt8, SKIP c)))",
        text("JSON(max_dynamic_paths=3, `a.b` UInt8, SKIP c)"),
    );
}

#[test]
fn skipped_paths_are_left_out() {
    assert_eq!(
        json_text("JSON(SKIP a.b)", r#"{"a":{"b":1,"c":2},"d":3}"#),
        r#"{"a":{"c":2},"d":3}"#
    );
    assert_eq!(
        json_text("JSON(SKIP REGEXP '^a')", r#"{"a":{"b":1,"c":2},"d":3}"#),
        r#"{"d":3}"#
    );
}

#[test]
fn an_element_of_a_json_expression_is_its_path_or_the_sub_object_under_it() {
    let mut db = mem();
    let j = "CAST('{\"a\":1,\"b\":{\"c\":2,\"d\":[1]},\"e\":{\"f\":{\"g\":\"x\"}}}' AS JSON)";
    assert_rows(
        &mut db,
        &format!(
            "SELECT to_string({j}.a), dynamic_type({j}.a), toTypeName({j}.a), to_string({j}.b), dynamic_type({j}.b)"
        ),
        &[vec![
            text("1"),
            text("Int64"),
            text("Dynamic"),
            text(r#"{"c":2,"d":[1]}"#),
            text("JSON"),
        ]],
    );
    assert_rows(
        &mut db,
        &format!(
            "SELECT to_string({j}.b.c), dynamic_type({j}.b.c), to_string({j}.e.f), to_string({j}.zz), dynamic_type({j}.zz)"
        ),
        &[vec![
            text("2"),
            text("Int64"),
            text(r#"{"g":"x"}"#),
            text(""),
            text("None"),
        ]],
    );
    assert_rows(
        &mut db,
        &format!("SELECT to_string(tuple_element({j}, 'b')), to_string(tuple_element({j}, 'e.f'))"),
        &[vec![text(r#"{"c":2,"d":[1]}"#), text(r#"{"g":"x"}"#)]],
    );
    // A column's `j.b` is the path `b` only.
    exec(&mut db, &format!("CREATE TABLE jt AS SELECT {j} AS j"));
    assert_rows(
        &mut db,
        "SELECT dynamic_type(j.b), dynamic_type(j.b.c) FROM jt",
        &[vec![text("None"), text("Int64")]],
    );
    // The sub-object keeps the limits and the skips, and the declared paths under it.
    let declared = "CAST('{\"b\":{\"c\":2,\"d\":\"x\"}}' AS JSON(max_dynamic_paths=10, max_dynamic_types=5, b.c UInt8, SKIP b.z))";
    assert_rows(
        &mut db,
        &format!(
            "SELECT to_string({declared}.b), dynamic_type({declared}.b), toTypeName({declared}.b), toTypeName(tuple_element({declared}, 'b.c'))"
        ),
        &[vec![
            text(r#"{"c":2,"d":"x"}"#),
            text("JSON(max_dynamic_types=5, max_dynamic_paths=10, c UInt8, SKIP `b.z`)"),
            text("Dynamic(max_types=5)"),
            text("UInt8"),
        ]],
    );
    assert_scalar(
        &mut db,
        "SELECT to_string(CAST('{\"b\":{}}' AS JSON(b.c UInt8)).b)",
        text(r#"{"c":0}"#),
    );
    // Over an array of objects the element of each.
    assert_rows(
        &mut db,
        "SELECT to_string(CAST('{\"a\":[{\"b\":1}]}' AS JSON).a.b), to_string(CAST('{\"a\":[{\"b\":{\"c\":1}}]}' AS JSON).a.b)",
        &[vec![text("[1]"), text(r#"['{"c":1}']"#)]],
    );
    for (sql, code, message) in [
        (
            format!("SELECT {j}.b.c.d"),
            ErrorCode::IllegalTypeOfArgument,
            "First argument for function tuple_element must be Tuple, JSON, Dynamic or array of these. Actual Int64",
        ),
        (
            format!("SELECT tuple_element({j}, 1)"),
            ErrorCode::IllegalTypeOfArgument,
            "Second argument of tuple_element with JSON first argument must be a constant String",
        ),
        (
            format!("SELECT tuple_element({j}, 'a', 5)"),
            ErrorCode::WrongArgumentCount,
            "Number of arguments for function tuple_element with JSON first argument doesn't match: passed 3, should be 2",
        ),
    ] {
        let e = assert_query_error(&mut db, &sql, code);
        assert_eq!(e.message(), message, "{sql}");
    }
}

#[test]
fn an_element_of_a_dynamic_value_is_the_element_of_the_value_it_holds() {
    let mut db = mem();
    let d = "CAST(CAST((1, 'x') AS Tuple(a UInt8, b String)) AS Dynamic(max_types=3))";
    assert_rows(
        &mut db,
        &format!(
            "SELECT tuple_element({d}, 'a'), dynamic_type(tuple_element({d}, 'a')), toTypeName(tuple_element({d}, 'a')), tuple_element({d}, 2)"
        ),
        &[vec![
            int(1),
            text("UInt8"),
            text("Dynamic(max_types=3)"),
            text("x"),
        ]],
    );
    assert_scalar(
        &mut db,
        &format!("SELECT tuple_element({d}, 'zz', 5)"),
        int(5),
    );
    assert_scalar(
        &mut db,
        "SELECT dynamic_type(tuple_element(CAST(NULL AS Dynamic), 'a'))",
        text("None"),
    );
    assert_rows(
        &mut db,
        "SELECT to_string(tuple_element(CAST([CAST('{\"a\":1}' AS JSON)] AS Dynamic), 'a')), \
         dynamic_type(tuple_element(CAST([CAST('{\"a\":1}' AS JSON)] AS Dynamic), 'a'))",
        &[vec![text("[1]"), text("Array(Dynamic)")]],
    );
    let e = assert_query_error(
        &mut db,
        &format!("SELECT tuple_element({d}, 'zz')"),
        ErrorCode::InvalidArgument,
    );
    assert_eq!(
        e.message(),
        "Tuple Tuple(a UInt8, b String) doesn't have element 'zz'"
    );
    let e = assert_query_error(
        &mut db,
        "SELECT tuple_element(CAST(1 AS Dynamic), 'a')",
        ErrorCode::IllegalTypeOfArgument,
    );
    assert_eq!(
        e.message(),
        "First argument for function tuple_element must be Tuple, JSON, Dynamic or array of these. Actual UInt8"
    );
}

#[test]
fn json_values_compare_by_their_paths() {
    let mut db = mem();
    assert_rows(
        &mut db,
        "SELECT CAST('{\"a\":1}' AS JSON) = CAST('{\"a\":1}' AS JSON), CAST('{\"a\":1}' AS JSON) = CAST('{\"a\":2}' AS JSON)",
        &[vec![int(1), int(0)]],
    );
}

#[test]
fn composites_convert_to_json_through_their_json_text() {
    let mut db = mem();
    assert_scalar(
        &mut db,
        "SELECT to_string(CAST(CAST((1, 'x') AS Tuple(a UInt8, b String)) AS JSON))",
        text(r#"{"a":1,"b":"x"}"#),
    );
    assert_scalar(
        &mut db,
        "SELECT to_string(CAST(map('a', 1, 'b', 2) AS JSON))",
        text(r#"{"a":1,"b":2}"#),
    );
}

#[test]
fn json_columns_store_and_read_back() {
    let mut db = mem();
    exec(
        &mut db,
        "CREATE TABLE jt (id Int64 PRIMARY KEY, j JSON(a UInt8, SKIP s))",
    );
    exec(
        &mut db,
        "INSERT INTO jt VALUES (1, '{\"a\":1,\"b\":{\"c\":[1,2]},\"s\":5}'), (2, '{\"b\":\"x\"}')",
    );
    assert_rows(
        &mut db,
        "SELECT id, to_string(j), j.a, toTypeName(j.a), dynamic_type(j.b) FROM jt ORDER BY id",
        &[
            vec![
                int(1),
                text(r#"{"a":1,"b":{"c":[1,2]}}"#),
                int(1),
                text("UInt8"),
                text("None"),
            ],
            vec![
                int(2),
                text(r#"{"a":0,"b":"x"}"#),
                int(0),
                text("UInt8"),
                text("String"),
            ],
        ],
    );
    assert_types(&mut db, "SELECT j FROM jt", &["JSON(a UInt8, SKIP s)"]);
    exec(
        &mut db,
        "CHANGE TABLE jt UPDATE j = '{\"a\":7}' WHERE id = 2",
    );
    assert_scalar(
        &mut db,
        "SELECT to_string(j) FROM jt WHERE id = 2",
        text(r#"{"a":7}"#),
    );
}

#[test]
fn malformed_json_text_is_incorrect_data() {
    let mut db = mem();
    for (sql, message) in [
        (
            "SELECT CAST('{\"a\":\"x\"}' AS JSON(a UInt8))",
            "Cannot insert data into JSON column: cannot parse UInt8 value here: \"x\" (while reading path a)",
        ),
        (
            "SELECT CAST('{\"a\":300}' AS JSON(a UInt8))",
            "Cannot insert data into JSON column: cannot convert Int64 value 300 to UInt8 (while reading path a)",
        ),
        (
            "SELECT CAST('{\"a\":1,\"a\":2}' AS JSON)",
            "Cannot insert data into JSON column: Duplicate path found during parsing JSON object: a",
        ),
        (
            "SELECT CAST('{\"a\":1' AS JSON)",
            "Cannot parse JSON object here: {\"a\":1",
        ),
        (
            "SELECT CAST('[1]' AS JSON)",
            "Cannot insert data into JSON column: Cannot read JSON object from JSON element: [1]",
        ),
    ] {
        let e = assert_query_error(&mut db, sql, ErrorCode::IncorrectData);
        assert_eq!(e.message(), message, "{sql}");
    }
    exec(&mut db, "CREATE TABLE jt (j JSON)");
    assert_exec_error(
        &mut db,
        "INSERT INTO jt VALUES ('{\"a\":')",
        ErrorCode::IncorrectData,
    );
}

#[test]
fn json_nesting_is_limited_to_1000_levels() {
    let mut db = mem();
    let nested = |levels: usize| format!("{}1{}", "{\"a\":".repeat(levels), "}".repeat(levels));
    let sql = format!("SELECT length(to_string(CAST('{}' AS JSON)))", nested(999));
    assert_scalar(&mut db, &sql, int(5995));
    let sql = format!("SELECT CAST('{}' AS JSON)", nested(1000));
    let e = assert_query_error(&mut db, &sql, ErrorCode::IncorrectData);
    assert_eq!(
        e.message(),
        "Cannot insert data into JSON column: Maximum JSON depth (1000) exceeded"
    );
    // Arrays inside an object count one level less.
    let arrays = format!("{{\"a\":{}{}}}", "[".repeat(1000), "]".repeat(1000));
    assert_scalar(
        &mut db,
        &format!("SELECT length(to_string(CAST('{arrays}' AS JSON)))"),
        int(2006),
    );
    // The deepest values are stored and read back as well.
    exec(&mut db, "CREATE TABLE deep (j JSON)");
    exec(
        &mut db,
        &format!("INSERT INTO deep VALUES ('{arrays}'), ('{}')", nested(999)),
    );
    assert_rows(
        &mut db,
        "SELECT length(to_string(j)) FROM deep ORDER BY 1",
        &[vec![int(2006)], vec![int(5995)]],
    );
    // And they are keys of grouping and sorting. A column's `j.a` is the path `a`, which
    // holds the arrays in one row and nothing (NULL, last) in the other.
    assert_rows(
        &mut db,
        "SELECT length(to_string(j.a)), count() FROM deep GROUP BY j.a ORDER BY j.a",
        &[vec![int(2000), int(1)], vec![int(0), int(1)]],
    );
}

#[test]
fn bad_json_declarations_are_invalid_type_definitions() {
    let mut db = mem();
    // The reason after the pattern is the regular expression engine's own text (RE2's
    // `missing ]: [` in the engine), so only the part before it is the reference's.
    let e = assert_query_error(
        &mut db,
        "SELECT CAST('{}' AS JSON(SKIP REGEXP '['))",
        ErrorCode::InvalidTypeDefinition,
    );
    assert!(
        e.message().starts_with("Invalid regexp '[': "),
        "{}",
        e.message()
    );
    for (ty, message) in [
        (
            "JSON(a.b UInt8, SKIP a)",
            "Path 'a.b' is specified with the data type ('UInt8') and matches the SKIP path prefix 'a'",
        ),
        (
            "JSON(a Nothing)",
            "JSON serialization doesn't support the return type schema: Nothing",
        ),
        (
            "JSON(a Map(UInt8, UInt8))",
            "JSON serialization doesn't support the return type schema: Map(UInt8, UInt8) with key type not String",
        ),
    ] {
        let e = assert_query_error(
            &mut db,
            &format!("SELECT CAST('{{}}' AS {ty})"),
            ErrorCode::InvalidTypeDefinition,
        );
        assert_eq!(e.message(), message, "{ty}");
        assert_exec_error(
            &mut db,
            &format!("CREATE TABLE bad (j {ty})"),
            ErrorCode::InvalidTypeDefinition,
        );
    }
}
