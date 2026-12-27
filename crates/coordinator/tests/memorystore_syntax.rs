/*! MemoryStore table definitions, settings, type storage, and exact refusal codes. */

use coordinator::ErrorCode;
use coordinator_engine::Engine;
use coordinator_types::Value;

fn run(db: &mut Box<dyn Engine>, sql: &[&str]) {
    for statement in sql {
        db.execute(statement)
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
}

fn rows(db: &mut Box<dyn Engine>, sql: &str) -> Vec<String> {
    let result = db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let render = |value: &Value| match value {
        Value::Null => "NULL".to_string(),
        Value::Int64(n) => n.to_string(),
        Value::UInt64(n) => n.to_string(),
        Value::String(s) => String::from_utf8_lossy(s).into_owned(),
        other => format!("{other:?}"),
    };
    result
        .rows
        .iter()
        .map(|row| row.iter().map(render).collect::<Vec<_>>().join("|"))
        .collect()
}

fn values(db: &mut Box<dyn Engine>, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}")).rows
}

#[test]
fn settings_are_canonical_and_alter_is_visible_in_the_catalog() {
    let mut db = coordinator_engine::open_in_memory().expect("open in memory");
    run(
        &mut db,
        &[
            "CREATE TABLE t(a Int64, b String) ENGINE = MemoryStore SETTINGS min_rows = 1, max_rows = 20, min_bytes = 0, max_bytes = 1000000",
            "INSERT INTO t VALUES (1, 'x'), (2, 'y')",
        ],
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT engine_clause FROM system.table_catalog WHERE database_name = 'default' AND object_name = 't'"
        ),
        ["MemoryStore SETTINGS min_rows = 1, max_rows = 20, min_bytes = 0, max_bytes = 1000000"]
    );
    run(
        &mut db,
        &["ALTER TABLE t MODIFY SETTING max_rows = 30, min_bytes = 5"],
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT engine_clause FROM system.table_catalog WHERE database_name = 'default' AND object_name = 't'"
        ),
        ["MemoryStore SETTINGS min_rows = 1, max_rows = 30, min_bytes = 5, max_bytes = 1000000"]
    );
    run(
        &mut db,
        &[
            "CREATE TABLE u(a Int64) ENGINE = MemoryStore",
            "ALTER TABLE u MODIFY SETTING max_rows = 3",
        ],
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT engine_clause FROM system.table_catalog WHERE database_name = 'default' AND object_name = 'u'"
        ),
        ["MemoryStore SETTINGS max_rows = 3"]
    );
    assert_eq!(rows(&mut db, "SELECT a, b FROM t"), ["1|x", "2|y"]);
}

#[test]
fn old_setting_names_are_rejected() {
    let mut db = coordinator_engine::open_in_memory().expect("open in memory");
    for old in [
        "min_bytes_to_keep",
        "max_bytes_to_keep",
        "min_rows_to_keep",
        "max_rows_to_keep",
    ] {
        let sql = format!("CREATE TABLE x(a Int64) ENGINE = MemoryStore SETTINGS {old} = 1");
        let error = db.execute(&sql).expect_err(&sql);
        assert_eq!(error.error_code(), ErrorCode::UnknownSetting);
        assert!(error.message().contains(old), "{error}");
    }
}

#[test]
fn every_wrong_clause_fails_with_its_code() {
    let cases = [
        (
            "CREATE TABLE x(a Int64) ENGINE = MemoryStore(1)",
            ErrorCode::InvalidEngineArguments,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MemoryStore SETTINGS compress = 1",
            ErrorCode::UnknownSetting,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MemoryStore SETTINGS max_rows_to_keep = 1",
            ErrorCode::UnknownSetting,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MemoryStore SETTINGS max_rows = -1",
            ErrorCode::InvalidSettingValue,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MemoryStore SETTINGS max_rows = 'x'",
            ErrorCode::InvalidSettingValue,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MemoryStore SETTINGS max_bytes = 1.5",
            ErrorCode::InvalidSettingValue,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MemoryStore SETTINGS min_rows = 5",
            ErrorCode::SettingConstraintViolation,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MemoryStore SETTINGS min_rows = 5, max_rows = 4",
            ErrorCode::SettingConstraintViolation,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MemoryStore SETTINGS min_bytes = 1",
            ErrorCode::SettingConstraintViolation,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MemoryStore ORDER BY a",
            ErrorCode::SortingKeyNotSupportedByEngine,
        ),
        (
            "CREATE TABLE x(a Int64) ENGINE = MemoryStore PRIMARY KEY a",
            ErrorCode::SortingKeyNotSupportedByEngine,
        ),
        (
            "CREATE TABLE x(a Int64 PRIMARY KEY) ENGINE = MemoryStore",
            ErrorCode::SortingKeyNotSupportedByEngine,
        ),
        (
            "ALTER TABLE m MODIFY SETTING min_rows = 5",
            ErrorCode::SettingConstraintViolation,
        ),
        (
            "ALTER TABLE m MODIFY SETTING compress = 1",
            ErrorCode::UnknownSetting,
        ),
        (
            "ALTER TABLE m MODIFY SETTING max_rows = -1",
            ErrorCode::InvalidSettingValue,
        ),
        (
            "ALTER TABLE p MODIFY SETTING max_rows = 1",
            ErrorCode::UnknownSetting,
        ),
    ];
    let mut db = coordinator_engine::open_in_memory().expect("open in memory");
    run(
        &mut db,
        &[
            "CREATE TABLE p(a Int64 PRIMARY KEY)",
            "CREATE TABLE m(a Int64) ENGINE = MemoryStore",
        ],
    );
    for (sql, code) in cases {
        let err = db.execute(sql).expect_err(sql);
        assert_eq!(err.error_code(), code, "{sql}: {err}");
    }
    assert_eq!(
        rows(
            &mut db,
            "SELECT object_name FROM system.table_catalog WHERE database_name = 'default' ORDER BY object_name"
        ),
        ["m", "p"],
        "no failed statement made an object"
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT engine_clause FROM system.table_catalog WHERE database_name = 'default' AND object_name = 'm'"
        ),
        ["MemoryStore"],
        "no failed ALTER changed the table"
    );

    let err = db
        .execute("CREATE TABLE x(a Int64) ENGINE = MemoryStore SETTINGS min_rows = 5")
        .expect_err("min without max");
    assert_eq!(
        err.message(),
        "setting min_rows of table engine MemoryStore cannot be higher than max_rows (5 > 0): x"
    );
    let err = db
        .execute("ALTER TABLE p MODIFY SETTING max_rows = 1")
        .expect_err("unknown setting");
    assert_eq!(err.error_code(), ErrorCode::UnknownSetting);
}

const SCALARS: [(&str, &str, &str); 35] = [
    ("UInt8", "255", "0"),
    ("UInt16", "65535", "1"),
    ("UInt32", "4294967295", "2"),
    ("UInt64", "18446744073709551615", "3"),
    ("UInt128", "340282366920938463463374607431768211455", "4"),
    (
        "UInt256",
        "115792089237316195423570985008687907853269984665640564039457584007913129639935",
        "5",
    ),
    ("Int8", "-128", "6"),
    ("Int16", "-32768", "7"),
    ("Int32", "-2147483648", "8"),
    ("Int64", "-9223372036854775808", "9"),
    ("Int128", "-170141183460469231731687303715884105728", "10"),
    ("Int256", "-1", "11"),
    ("Float16", "1.5", "-2.25"),
    ("Float32", "1.5", "-2.25"),
    ("Float64", "0.1", "1e300"),
    ("BFloat16", "1.5", "-2"),
    ("Bool", "true", "false"),
    ("Decimal(9, 2)", "-9999999.99", "1.5"),
    ("Decimal(38, 10)", "1.5", "0"),
    ("Decimal(76, 20)", "1.5", "-1"),
    ("String", "'abc'", "''"),
    ("FixedString(2)", "'ab'", "'c'"),
    ("Date", "'2024-02-29'", "'1970-01-01'"),
    ("Date32", "'1900-01-01'", "'2299-12-31'"),
    (
        "DateTime('UTC')",
        "'2024-01-02 03:04:05'",
        "'1970-01-01 00:00:00'",
    ),
    (
        "DateTime64(3, 'UTC')",
        "'2024-01-02 03:04:05.678'",
        "'1900-01-01 00:00:00.000'",
    ),
    (
        "UUID",
        "'61f0c404-5cb3-11e7-907b-a6006ad3dba0'",
        "'00000000-0000-0000-0000-000000000000'",
    ),
    ("IPv4", "'1.2.3.4'", "'0.0.0.0'"),
    ("IPv6", "'2001:db8::1'", "'::'"),
    ("Enum8('a' = -1, 'b' = 5)", "'a'", "'b'"),
    ("Enum16('x' = -1000, 'y' = 1000)", "'y'", "'x'"),
    ("Nullable(UInt32)", "NULL", "3"),
    ("Nullable(String)", "'x'", "NULL"),
    ("LowCardinality(String)", "'lc'", "''"),
    ("LowCardinality(Nullable(String))", "NULL", "'n'"),
];

const COMPOSITES: [(&str, &str, &str); 11] = [
    ("Array(Nullable(String))", "['s', NULL]", "[]"),
    (
        "Tuple(x Int8, y Map(String, Array(UInt8)))",
        "(1, map('m', [2, 1]))",
        "(-1, map())",
    ),
    ("Variant(String, UInt64)", "'v'", "7"),
    ("Dynamic(max_types = 1)", "[1, 2]", "'d'"),
    (
        "JSON(max_dynamic_paths = 1, p Int64)",
        "'{\"p\": 1, \"a\": 2}'",
        "'{\"b\": [1, 2]}'",
    ),
    ("Geometry", "(1, 0.5)::Point", "[(0, 0), (1, 1)]::Ring"),
    ("QBit(Float32, 3)", "[1, -0.5, 1000]", "[0, 0, 0]"),
    ("Array(LowCardinality(String))", "['l', 'm', 'l']", "[]"),
    ("Tuple()", "()", "()"),
    ("Nested(x Int64, y String)", "[1, 2], ['n', '']", "[], []"),
    ("Map(String, UInt64)", "map('k', 1)", "map()"),
];

#[test]
fn every_column_type_reads_back_as_written() {
    let columns: Vec<String> = SCALARS
        .iter()
        .chain(&COMPOSITES)
        .enumerate()
        .map(|(i, (ty, _, _))| format!("c{i} {ty}"))
        .collect();
    let row = |second: bool, k: i64| -> String {
        let literals: Vec<&str> = SCALARS
            .iter()
            .chain(&COMPOSITES)
            .map(|c| if second { c.2 } else { c.1 })
            .collect();
        format!("({k}, {})", literals.join(", "))
    };
    let insert = |table: &str| {
        format!(
            "INSERT INTO {table} VALUES {}, {}",
            row(false, 1),
            row(true, 2)
        )
    };
    let mut db = coordinator_engine::open_in_memory().expect("open in memory");
    run(
        &mut db,
        &[
            &format!(
                "CREATE TABLE m(k Int64, {}) ENGINE = MemoryStore",
                columns.join(", ")
            ),
            &format!("CREATE TABLE b(k Int64, {})", columns.join(", ")),
            &insert("m"),
            &insert("b"),
        ],
    );

    let names = db
        .query("SELECT * FROM b LIMIT 0")
        .expect("the columns")
        .columns;
    let copy = |table: &str, filter: &str| {
        format!(
            "INSERT INTO {table} SELECT k + 10, {} FROM b{filter}",
            names[1..].join(", ")
        )
    };
    run(&mut db, &[&copy("m", ""), &copy("b", " WHERE k < 10")]);
    let want = values(&mut db, "SELECT * FROM b ORDER BY k");
    assert_eq!(want.len(), 4);
    assert_eq!(values(&mut db, "SELECT * FROM m ORDER BY k"), want);

    assert_eq!(
        values(&mut db, "SELECT c19, c34 FROM m ORDER BY k"),
        values(&mut db, "SELECT c19, c34 FROM b ORDER BY k")
    );
    assert_eq!(rows(&mut db, "SELECT count() FROM m"), ["4"]);
}
