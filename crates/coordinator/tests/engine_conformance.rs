/*! Engine conformance against ColumnStore, including independent expected rows and MemoryStore tables. */

mod engine_conformance {
    pub mod broken;
    pub mod testlog;
}

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use coordinator::ErrorCode;
use coordinator_catalog::{Capabilities, Capability, IndexDef, TableDef};
use coordinator_engine::{Engine, EngineRegistry, builtin_registry};
use coordinator_sql::CreateIndex;
use coordinator_storage::{
    EngineState, IndexKind, ReadCtx, ScanCursor, ScanRequest, StorageEngine, StorageTable,
};
use coordinator_types::{DataType, QueryResult, Row, Value};

use engine_conformance::broken::{Broken, Fault};

fn column_store() -> Arc<dyn StorageEngine> {
    Arc::clone(
        builtin_registry()
            .engine("ColumnStore")
            .expect("ColumnStore is built in"),
    )
}

fn memory() -> Arc<dyn StorageEngine> {
    Arc::clone(
        builtin_registry()
            .engine("MemoryStore")
            .expect("Memory is built in"),
    )
}

fn vector_store() -> Arc<dyn StorageEngine> {
    Arc::clone(
        builtin_registry()
            .engine("VectorStore")
            .expect("VectorStore is built in"),
    )
}

fn engines() -> Vec<Arc<dyn StorageEngine>> {
    vec![
        Arc::new(engine_conformance::testlog::TestLog),
        column_store(),
        memory(),
        vector_store(),
    ]
}

fn broken_engines() -> Vec<Arc<dyn StorageEngine>> {
    vec![
        Arc::new(Broken::new(
            Arc::new(engine_conformance::testlog::TestLog),
            Fault::IgnoresRollback,
        )),
        Arc::new(Broken::new(column_store(), Fault::LosesRow)),
        Arc::new(Broken::new(memory(), Fault::LosesRow)),
        Arc::new(Broken::new(vector_store(), Fault::LosesRow)),
    ]
}

enum Step {
    Sql(String),

    Rows(String, Vec<String>),

    Fails(String, ErrorCode),

    Second(String),

    Keyed(String, String),

    Reopen,

    Hold(String),

    Released(Vec<String>),
}

struct Case {
    name: String,

    requires: Capabilities,

    types: Vec<String>,
    steps: Vec<Step>,
}

fn sql(text: &str) -> Step {
    Step::Sql(text.to_string())
}

fn rows(text: &str, want: &[&str]) -> Step {
    Step::Rows(
        text.to_string(),
        want.iter().map(|r| r.to_string()).collect(),
    )
}

fn fails(text: &str, code: ErrorCode) -> Step {
    Step::Fails(text.to_string(), code)
}

fn second(text: &str) -> Step {
    Step::Second(text.to_string())
}

fn keyed(text: &str, key: &str) -> Step {
    Step::Keyed(text.to_string(), key.to_string())
}

fn hold(text: &str) -> Step {
    Step::Hold(text.to_string())
}

fn released(want: &[&str]) -> Step {
    Step::Released(want.iter().map(|r| r.to_string()).collect())
}

fn case(name: &str, requires: Capabilities, types: &[&str], steps: Vec<Step>) -> Case {
    Case {
        name: name.to_string(),
        requires,
        types: types.iter().map(|t| t.to_string()).collect(),
        steps,
    }
}

const PARKING: &str = "CREATE TABLE parking(x Int64) ENGINE = Parking";

const BASIC: &[&str] = &["Int64", "String", "Nullable(Float64)"];

const TYPES: &[(&str, Option<&str>, [&str; 3])] = &[
    ("Bool", Some("Nullable(Bool)"), ["true", "false", "true"]),
    ("UInt8", Some("Nullable(UInt8)"), ["0", "255", "7"]),
    ("UInt16", Some("Nullable(UInt16)"), ["0", "65535", "300"]),
    (
        "UInt32",
        Some("Nullable(UInt32)"),
        ["0", "4294967295", "70000"],
    ),
    (
        "UInt64",
        Some("Nullable(UInt64)"),
        ["0", "18446744073709551615", "5000000000"],
    ),
    ("UInt128", Some("Nullable(UInt128)"), ["0", "5", "7"]),
    ("UInt256", Some("Nullable(UInt256)"), ["0", "5", "7"]),
    ("Int8", Some("Nullable(Int8)"), ["-128", "127", "0"]),
    (
        "Int16",
        Some("Nullable(Int16)"),
        ["-32768", "32767", "-300"],
    ),
    (
        "Int32",
        Some("Nullable(Int32)"),
        ["-2147483648", "2147483647", "-70000"],
    ),
    (
        "Int64",
        Some("Nullable(Int64)"),
        ["-9223372036854775807", "9223372036854775807", "-5000000000"],
    ),
    ("Int128", Some("Nullable(Int128)"), ["-5", "5", "0"]),
    ("Int256", Some("Nullable(Int256)"), ["-7", "7", "0"]),
    ("Float16", Some("Nullable(Float16)"), ["1.5", "-2.25", "0"]),
    ("BFloat16", Some("Nullable(BFloat16)"), ["1.5", "-2", "0"]),
    ("Float32", Some("Nullable(Float32)"), ["0.5", "-1.25", "3"]),
    (
        "Float64",
        Some("Nullable(Float64)"),
        ["0.1", "-1e300", "3.5"],
    ),
    (
        "Decimal(10, 2)",
        Some("Nullable(Decimal(10, 2))"),
        ["12.34", "-0.5", "0"],
    ),
    (
        "Decimal128(5)",
        Some("Nullable(Decimal128(5))"),
        ["1.5", "-2.25", "0"],
    ),
    (
        "String",
        Some("Nullable(String)"),
        ["''", "'it''s'", "'üñí'"],
    ),
    (
        "FixedString(3)",
        Some("Nullable(FixedString(3))"),
        ["'ab'", "'abc'", "''"],
    ),
    (
        "Date",
        Some("Nullable(Date)"),
        ["'2024-01-05'", "'1970-01-01'", "'2149-06-06'"],
    ),
    (
        "Date32",
        Some("Nullable(Date32)"),
        ["'1950-01-05'", "'2024-01-05'", "'1900-01-01'"],
    ),
    (
        "DateTime('UTC')",
        Some("Nullable(DateTime('UTC'))"),
        [
            "'2024-01-05 10:20:30'",
            "'1970-01-01 00:00:00'",
            "'2100-01-01 00:00:00'",
        ],
    ),
    (
        "DateTime64(3, 'UTC')",
        Some("Nullable(DateTime64(3, 'UTC'))"),
        [
            "'2024-01-05 10:20:30.123'",
            "'1970-01-01 00:00:00.000'",
            "'2100-01-01 00:00:00.999'",
        ],
    ),
    (
        "Time",
        Some("Nullable(Time)"),
        ["'10:20:30'", "'00:00:00'", "'23:59:59'"],
    ),
    (
        "Time64(3)",
        Some("Nullable(Time64(3))"),
        ["'10:20:30.5'", "'00:00:00.000'", "'23:59:59.999'"],
    ),
    (
        "UUID",
        Some("Nullable(UUID)"),
        [
            "'61f0c404-5cb3-11e7-907b-a6006ad3dba0'",
            "'00000000-0000-0000-0000-000000000001'",
            "'00000000-0000-0000-0000-000000000000'",
        ],
    ),
    (
        "IPv4",
        Some("Nullable(IPv4)"),
        ["'127.0.0.1'", "'0.0.0.0'", "'255.255.255.255'"],
    ),
    (
        "IPv6",
        Some("Nullable(IPv6)"),
        ["'::1'", "'::'", "'2001:db8::1'"],
    ),
    (
        "Enum8('a' = -1, 'b' = 2)",
        Some("Nullable(Enum8('a' = -1, 'b' = 2))"),
        ["'a'", "'b'", "'a'"],
    ),
    (
        "Enum16('a' = 1000, 'b' = -1000)",
        Some("Nullable(Enum16('a' = 1000, 'b' = -1000))"),
        ["'b'", "'a'", "'b'"],
    ),
    (
        "LowCardinality(String)",
        Some("LowCardinality(Nullable(String))"),
        ["'x'", "'y'", "'x'"],
    ),
    ("Array(Int64)", None, ["[1, 2]", "[]", "[3]"]),
    (
        "Tuple(a Int64, b String)",
        None,
        ["(1, 'x')", "(2, '')", "(0, 'z')"],
    ),
    (
        "Map(String, Int64)",
        None,
        ["map('a', 1)", "map()", "map('b', 2, 'c', 3)"],
    ),
    (
        "LowCardinality(FixedString(2))",
        Some("LowCardinality(Nullable(FixedString(2)))"),
        ["'ab'", "'c'", "''"],
    ),
    (
        "SimpleAggregateFunction(sum, UInt64)",
        Some("SimpleAggregateFunction(sum, Nullable(UInt64))"),
        ["1", "2", "3"],
    ),
    (
        "IntervalDay",
        Some("Nullable(IntervalDay)"),
        ["INTERVAL 1 DAY", "INTERVAL -2 DAY", "INTERVAL 0 DAY"],
    ),
    (
        "Array(Nullable(String))",
        None,
        ["['a', NULL]", "[]", "[NULL, '']"],
    ),
    ("Array(Array(Int64))", None, ["[[1, 2], []]", "[]", "[[3]]"]),
    (
        "Array(LowCardinality(String))",
        None,
        ["['a', 'b', 'a']", "[]", "['c']"],
    ),
    (
        "Map(LowCardinality(String), Array(Nullable(Int64)))",
        None,
        ["map('a', [1, NULL])", "map()", "map('b', [], 'c', [3])"],
    ),
    (
        "Tuple(a Nullable(Int64), b Array(String))",
        None,
        ["(1, ['x'])", "(NULL, [])", "(3, ['', 'y'])"],
    ),
    (
        "JSON(a Int64)",
        None,
        [
            "'{\"a\": 1, \"b\": \"x\"}'",
            "'{}'::JSON(a Int64)",
            "'{\"c\": [1, 2], \"d\": {\"e\": true}}'",
        ],
    ),
    ("Point", None, ["(1.5, 2)", "(0, 0)", "(-1, 3)"]),
    ("Ring", None, ["[(0, 0), (1, 0)]", "[]", "[(1, 1)]"]),
    (
        "MultiPolygon",
        None,
        ["[[[(0, 0), (1, 0)]]]", "[]", "[[[(1, 1)], []]]"],
    ),
    (
        "QBit(Float32, 4)",
        None,
        [
            "[1, 2, 3, 4]",
            "[0, 0, 0, 0]::QBit(Float32, 4)",
            "[-1.5, 0.5, 9, 1e10]",
        ],
    ),
];

const TEXT_FILTERED_TYPES: &[(&str, [&str; 3])] = &[
    ("Variant(String, Int64)", ["'a'", "5", "NULL"]),
    ("Dynamic", ["1", "'a'", "[1, 2]"]),
    (
        "Geometry",
        ["(1, 2)::Point", "[(1, 2), (3, 4)]::Ring", "NULL"],
    ),
    ("Tuple()", ["()", "()", "()"]),
];

fn type_case(ty: &str, nullable: Option<&str>, values: &[&str; 3], filter: &str) -> Case {
    let [v0, v1, v2] = values;
    let (columns, insert, append, types) = match nullable {
        Some(n) => (
            format!("k Int64, v {ty}, n {n}"),
            format!("INSERT INTO t VALUES (1, {v0}, NULL), (2, {v1}, {v0}), (3, {v2}, {v1})"),
            format!("INSERT INTO t VALUES (4, {v2}, {v2})"),
            vec![ty, n],
        ),
        None => (
            format!("k Int64, v {ty}"),
            format!("INSERT INTO t VALUES (1, {v0}), (2, {v1}), (3, {v2})"),
            format!("INSERT INTO t VALUES (4, {v2})"),
            vec![ty],
        ),
    };
    let mut steps = vec![
        Step::Sql(format!("CREATE TABLE t({columns})")),
        Step::Sql(insert),
        sql("SELECT * FROM t ORDER BY k"),
        Step::Sql(format!("SELECT k FROM t WHERE {filter} ORDER BY k")),
        sql("SELECT count() FROM t"),
    ];
    if nullable.is_some() {
        steps.push(sql("SELECT count(n), count() - count(n) FROM t"));
        steps.push(sql(
            "SELECT n IS NULL AS missing, count() FROM t GROUP BY missing ORDER BY missing",
        ));
    }
    steps.extend([
        Step::Reopen,
        sql("SELECT * FROM t ORDER BY k"),
        Step::Sql(append),
        sql("SELECT * FROM t ORDER BY k"),
    ]);
    let mut all = vec!["Int64"];
    all.extend(types);
    case(&format!("type {ty}"), Capabilities::EMPTY, &all, steps)
}

fn cases() -> Vec<Case> {
    let none = Capabilities::EMPTY;
    let mut all = vec![
        case(
            "rows: insert, select, filter, order, group",
            none,
            BASIC,
            vec![
                sql("CREATE TABLE t(a Int64, b String, c Nullable(Float64))"),
                sql(
                    "INSERT INTO t VALUES (3, 'c', NULL), (1, 'a', 1.5), (2, 'b', 2.5), (4, 'a', NULL)",
                ),
                sql("INSERT INTO t VALUES (5, 'e', 0.25)"),
                rows(
                    "SELECT a, b, c FROM t ORDER BY a",
                    &["1|a|1.5", "2|b|2.5", "3|c|NULL", "4|a|NULL", "5|e|0.25"],
                ),
                sql("SELECT * FROM t"),
                rows(
                    "SELECT a, b FROM t WHERE b = 'a' AND a > 1 ORDER BY a",
                    &["4|a"],
                ),
                rows(
                    "SELECT b, count(), sum(a) FROM t GROUP BY b ORDER BY b",
                    &["a|2|5", "b|1|2", "c|1|3", "e|1|5"],
                ),
                sql("SELECT b, avg(c), min(c), max(c) FROM t GROUP BY b ORDER BY b"),
                rows(
                    "SELECT count(), count(c), min(a), max(a) FROM t",
                    &["5|3|1|5"],
                ),
                rows("SELECT a FROM t ORDER BY a DESC LIMIT 2", &["5", "4"]),
                rows("SELECT DISTINCT b FROM t ORDER BY b", &["a", "b", "c", "e"]),
                rows("SELECT a FROM t WHERE c IS NULL ORDER BY a", &["3", "4"]),
                sql("SELECT a, b FROM t WHERE a BETWEEN 2 AND 4 OR b LIKE 'e%' ORDER BY b, a"),
                sql("SELECT a, row_number() OVER (PARTITION BY b ORDER BY a) FROM t ORDER BY a"),
            ],
        ),
        case(
            "an empty table",
            none,
            BASIC,
            vec![
                sql("CREATE TABLE t(a Int64, b String)"),
                rows("SELECT count() FROM t", &["0"]),
                sql("SELECT * FROM t"),
                sql("SELECT min(a), max(a), sum(a) FROM t"),
                Step::Reopen,
                rows("SELECT count() FROM t", &["0"]),
            ],
        ),
        case(
            "an insert that reads its own table",
            none,
            BASIC,
            vec![
                sql("CREATE TABLE t(a Int64, b String)"),
                sql("INSERT INTO t VALUES (1, 'x'), (2, 'y')"),
                sql("INSERT INTO t SELECT a + 10, b FROM t"),
                sql("INSERT INTO t SELECT a + 100, b FROM t"),
                rows("SELECT count(), sum(a) FROM t", &["8|452"]),
                sql("SELECT * FROM t ORDER BY a"),
            ],
        ),
        case(
            "many rows",
            none,
            BASIC,
            vec![
                sql("CREATE TABLE t(a Int64, b String)"),
                sql(
                    "INSERT INTO t SELECT (x.n - 1) * 50 + y.n, to_string(((x.n - 1) * 50 + y.n) % 7) FROM \
                     (WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 100) SELECT n FROM c) x, \
                     (WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 50) SELECT n FROM c) y",
                ),
                rows(
                    "SELECT count(), sum(a), min(a), max(a) FROM t",
                    &["5000|12502500|1|5000"],
                ),
                sql("SELECT b, count(), sum(a) FROM t GROUP BY b ORDER BY b"),
                sql("SELECT a FROM t WHERE a % 1000 = 0 ORDER BY a"),
                Step::Reopen,
                rows("SELECT count(), sum(a) FROM t", &["5000|12502500"]),
                sql("INSERT INTO t SELECT a + 5000, b FROM t WHERE a <= 100"),
                rows("SELECT count(), max(a) FROM t", &["5100|5100"]),
            ],
        ),
        case(
            "a sorting key",
            none,
            BASIC,
            vec![
                keyed(
                    "CREATE TABLE t(a Int64, b String, c Nullable(Float64))",
                    "(b, a)",
                ),
                sql(
                    "INSERT INTO t VALUES (3, 'c', NULL), (1, 'a', 1.5), (2, 'b', NULL), (1, 'b', 2.5)",
                ),
                sql("INSERT INTO t VALUES (5, 'a', 0), (0, 'z', NULL)"),
                sql("INSERT INTO t VALUES (4, 'b', 4)"),
                fails(
                    "INSERT INTO t VALUES (9, 'q', 9), (9 % 0, 'q', 9)",
                    ErrorCode::IllegalDivision,
                ),
                sql("INSERT INTO t SELECT a + 10, b, c FROM t WHERE b <> 'z'"),
                rows(
                    "SELECT a, b FROM t WHERE b = 'b' ORDER BY a",
                    &["1|b", "2|b", "4|b", "11|b", "12|b", "14|b"],
                ),
                rows("SELECT count() FROM t WHERE b >= 'b' AND b < 'z'", &["8"]),
                sql("SELECT a, b, c FROM t WHERE b IN ('a', 'c') AND a > 2 ORDER BY a"),
                sql("SELECT * FROM t WHERE b BETWEEN 'a' AND 'b' ORDER BY a, b"),
                sql("SELECT b, count(), sum(a), count(c) FROM t GROUP BY b ORDER BY b"),
                rows("SELECT count() FROM t", &["13"]),
                Step::Reopen,
                sql("SELECT * FROM t ORDER BY b, a"),
                sql("INSERT INTO t VALUES (7, 'm', 7)"),
                rows("SELECT a FROM t WHERE b = 'm'", &["7"]),
            ],
        ),
        case(
            "many rows under a sorting key",
            none,
            BASIC,
            vec![
                keyed(
                    "CREATE TABLE t(a Int64, b String)",
                    "(b, a) PRIMARY KEY b SETTINGS index_step = 64",
                ),
                sql(
                    "INSERT INTO t SELECT (x.n - 1) * 50 + y.n, to_string(((x.n - 1) * 50 + y.n) % 7) FROM \
                     (WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 100) SELECT n FROM c) x, \
                     (WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 50) SELECT n FROM c) y",
                ),
                rows(
                    "SELECT count(), sum(a), min(a), max(a) FROM t",
                    &["5000|12502500|1|5000"],
                ),
                sql("SELECT count(), sum(a) FROM t WHERE b = '3'"),
                sql("SELECT count() FROM t WHERE b >= '2' AND b <= '4'"),
                sql("SELECT a FROM t WHERE b = '5' AND a < 100 ORDER BY a"),
                sql("SELECT b, min(a), max(a) FROM t WHERE b IN ('0', '6') GROUP BY b ORDER BY b"),
                Step::Reopen,
                sql("SELECT count() FROM t WHERE b > '5'"),
                sql("INSERT INTO t SELECT a + 5000, b FROM t WHERE b = '1'"),
                sql("SELECT count(), sum(a) FROM t WHERE b = '1'"),
                rows("SELECT count() FROM t", &["5715"]),
            ],
        ),
        case(
            "joins and subqueries across engines",
            none,
            BASIC,
            vec![
                sql("CREATE TABLE t(a Int64, b String)"),
                sql("CREATE TABLE r(a Int64, name String) ENGINE = MemoryStore"),
                sql("INSERT INTO t VALUES (1, 'x'), (2, 'y'), (3, 'z')"),
                sql("INSERT INTO r VALUES (1, 'one'), (3, 'three'), (4, 'four')"),
                rows(
                    "SELECT t.a, t.b, r.name FROM t JOIN r ON t.a = r.a ORDER BY t.a",
                    &["1|x|one", "3|z|three"],
                ),
                sql("SELECT t.a, r.name FROM t LEFT JOIN r ON t.a = r.a ORDER BY t.a"),
                sql("SELECT r.a, t.b FROM r LEFT JOIN t ON t.a = r.a ORDER BY r.a"),
                sql("SELECT x.a, y.a FROM t x JOIN t y ON x.a < y.a ORDER BY x.a, y.a"),
                rows(
                    "SELECT a FROM t WHERE a IN (SELECT a FROM r) ORDER BY a",
                    &["1", "3"],
                ),
                sql("SELECT a, (SELECT name FROM r WHERE r.a = t.a) FROM t ORDER BY a"),
                sql(
                    "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM r WHERE r.a = t.a + 1) ORDER BY a",
                ),
                rows("SELECT count() FROM t, r", &["9"]),
                sql("INSERT INTO r SELECT a + 10, b FROM t"),
                sql("INSERT INTO t SELECT a + 20, name FROM r WHERE a < 10"),
                sql("SELECT * FROM t ORDER BY a"),
                sql("SELECT * FROM r ORDER BY a"),
                sql("SELECT a FROM t UNION DISTINCT SELECT a FROM r ORDER BY a"),
            ],
        ),
        case(
            "every statement commits on its own",
            none,
            BASIC,
            vec![
                sql("CREATE TABLE t(a Int64, b String)"),
                sql("INSERT INTO t VALUES (1, 'committed')"),
                rows("SELECT a FROM t ORDER BY a", &["1"]),
                fails(
                    "INSERT INTO t VALUES (2, 'undone'), (3 % 0, 'undone')",
                    ErrorCode::IllegalDivision,
                ),
                rows("SELECT a FROM t ORDER BY a", &["1"]),
                sql("INSERT INTO t VALUES (4, 'after the failure')"),
                rows(
                    "SELECT a, b FROM t ORDER BY a",
                    &["1|committed", "4|after the failure"],
                ),
                fails(
                    "INSERT INTO t VALUES (5, 'second failure'), (5 % 0, 'second failure')",
                    ErrorCode::IllegalDivision,
                ),
                sql("INSERT INTO t VALUES (6, 'two statements')"),
                sql("INSERT INTO t VALUES (7, 'two statements')"),
                fails("ROLLBACK", ErrorCode::InvalidTransactionState),
                fails("COMMIT", ErrorCode::InvalidTransactionState),
                sql("BEGIN TRANSACTION"),
                fails("START TRANSACTION", ErrorCode::InvalidTransactionState),
                sql("ROLLBACK"),
                rows(
                    "SELECT a, b FROM t ORDER BY a",
                    &[
                        "1|committed",
                        "4|after the failure",
                        "6|two statements",
                        "7|two statements",
                    ],
                ),
                Step::Reopen,
                rows("SELECT a FROM t ORDER BY a", &["1", "4", "6", "7"]),
            ],
        ),
        case(
            "a failed statement is undone",
            none,
            BASIC,
            vec![
                sql("CREATE TABLE t(a Int64, b String)"),
                sql("INSERT INTO t VALUES (1, 'x')"),
                fails(
                    "INSERT INTO t VALUES (2, 'x'), (3 % 0, 'x')",
                    ErrorCode::IllegalDivision,
                ),
                rows("SELECT a FROM t ORDER BY a", &["1"]),
                sql("INSERT INTO t VALUES (4, 'x')"),
                sql("INSERT INTO t VALUES (5, 'x')"),
                fails(
                    "INSERT INTO t VALUES (6, 'x'), (7 % 0, 'x')",
                    ErrorCode::IllegalDivision,
                ),
                fails(
                    "INSERT INTO t SELECT a % 0, b FROM t",
                    ErrorCode::IllegalDivision,
                ),
                sql("INSERT INTO t VALUES (8, 'x')"),
                rows("SELECT a FROM t ORDER BY a", &["1", "4", "5", "8"]),
                sql("CREATE TABLE c(a Int64, CONSTRAINT positive CHECK (a < 3))"),
                fails(
                    "INSERT INTO c VALUES (1), (2), (3)",
                    ErrorCode::CheckViolation,
                ),
                sql("INSERT INTO c VALUES (0)"),
                rows("SELECT a FROM c", &["0"]),
                Step::Reopen,
                rows("SELECT a FROM t ORDER BY a", &["1", "4", "5", "8"]),
                rows("SELECT a FROM c", &["0"]),
            ],
        ),
        case(
            "CREATE TABLE AS SELECT",
            none,
            BASIC,
            vec![
                sql("CREATE TABLE t(a Int64, b String)"),
                sql("INSERT INTO t VALUES (1, 'x'), (2, 'y'), (3, 'z')"),
                sql("CREATE TABLE c AS SELECT a * 2 AS d, b FROM t WHERE a > 1"),
                rows("SELECT d, b FROM c ORDER BY d", &["4|y", "6|z"]),
                sql("CREATE TABLE bt ENGINE = MemoryStore AS SELECT * FROM c"),
                sql("CREATE TABLE back AS SELECT * FROM bt"),
                sql("SELECT * FROM back ORDER BY d"),
                fails(
                    "CREATE TABLE bad AS SELECT a % 0 AS z FROM t",
                    ErrorCode::IllegalDivision,
                ),
                fails("SELECT * FROM bad", ErrorCode::UnknownTable),
                sql("CREATE TABLE bad AS SELECT a FROM t"),
                Step::Reopen,
                sql("SELECT * FROM c ORDER BY d"),
                sql("SELECT * FROM bad ORDER BY a"),
            ],
        ),
        case(
            "rename and drop",
            none,
            BASIC,
            vec![
                sql("CREATE TABLE t(a Int64, b String)"),
                sql("INSERT INTO t VALUES (1, 'x'), (2, 'y')"),
                sql("RENAME TABLE t TO u"),
                fails("SELECT * FROM t", ErrorCode::UnknownTable),
                rows("SELECT a FROM u ORDER BY a", &["1", "2"]),
                sql("INSERT INTO u VALUES (3, 'z')"),
                Step::Reopen,
                rows("SELECT a FROM u ORDER BY a", &["1", "2", "3"]),
                sql("DROP TABLE u"),
                fails("SELECT * FROM u", ErrorCode::UnknownTable),
                sql("CREATE TABLE u(a Int64, b String)"),
                rows("SELECT count() FROM u", &["0"]),
                sql("INSERT INTO u VALUES (9, 'new')"),
                sql("DROP TABLE u"),
                sql("CREATE TABLE u(a Int64, b String)"),
                sql("INSERT INTO u VALUES (10, 'newer')"),
                rows("SELECT a, b FROM u ORDER BY a", &["10|newer"]),
                fails(
                    "CREATE TABLE v AS SELECT a % 0 AS a FROM u",
                    ErrorCode::IllegalDivision,
                ),
                fails("SELECT * FROM v", ErrorCode::UnknownTable),
                sql("CREATE TABLE v(a Int64)"),
                rows("SELECT count() FROM v", &["0"]),
                Step::Reopen,
                rows("SELECT a, b FROM u ORDER BY a", &["10|newer"]),
                rows("SELECT count() FROM v", &["0"]),
            ],
        ),
        case(
            "two connections",
            none,
            BASIC,
            vec![
                sql(PARKING),
                sql("CREATE TABLE t(a Int64, b String)"),
                sql("INSERT INTO t VALUES (1, 'x')"),
                second("SELECT a FROM t ORDER BY a"),
                sql("INSERT INTO t VALUES (2, 'y')"),
                second("SELECT a FROM t ORDER BY a"),
                second("INSERT INTO t VALUES (3, 'z')"),
                rows("SELECT a FROM t ORDER BY a", &["1", "2", "3"]),
                hold(
                    "SELECT (SELECT count() FROM t), (SELECT count() FROM parking), (SELECT max(a) FROM t)",
                ),
                sql("INSERT INTO t VALUES (4, 'w')"),
                second("SELECT count() FROM t"),
                released(&["3|0|3"]),
                second("SELECT count() FROM t"),
                second("CREATE TABLE u(a Int64)"),
                second("INSERT INTO u VALUES (7)"),
                rows("SELECT a FROM u", &["7"]),
            ],
        ),
        case(
            "a table dropped while another connection reads it",
            none,
            BASIC,
            vec![
                sql(PARKING),
                sql("CREATE TABLE t(a Int64, b String)"),
                sql("INSERT INTO t VALUES (1, 'x'), (2, 'y')"),
                hold(
                    "SELECT (SELECT count() FROM parking), (SELECT count() FROM t), (SELECT min(b) FROM t), (SELECT max(b) FROM t)",
                ),
                sql("DROP TABLE t"),
                fails("SELECT * FROM t", ErrorCode::UnknownTable),
                released(&["0|2|x|y"]),
                sql("CREATE TABLE t(a Int64, b String)"),
                sql("INSERT INTO t VALUES (3, 'z')"),
                second("SELECT a, b FROM t ORDER BY a"),
            ],
        ),
        case(
            "a table made again after a drop survives a reopen",
            Capabilities::from(Capability::Persistence),
            BASIC,
            vec![
                sql("CREATE TABLE t(a Int64, b String)"),
                sql("INSERT INTO t VALUES (1, 'x'), (2, 'y')"),
                sql("DROP TABLE t"),
                sql("CREATE TABLE t(a Int64, b String)"),
                sql("INSERT INTO t VALUES (3, 'z')"),
                Step::Reopen,
                rows("SELECT a, b FROM t ORDER BY a", &["3|z"]),
            ],
        ),
        case(
            "a table created again after its failed create",
            none,
            BASIC,
            vec![
                sql("CREATE TABLE s(a Int64)"),
                sql("INSERT INTO s VALUES (1), (2)"),
                fails(
                    "CREATE TABLE v AS SELECT a, a + 1 AS b, 1 % (a - 2) AS c FROM s",
                    ErrorCode::IllegalDivision,
                ),
                fails("SELECT * FROM v", ErrorCode::UnknownTable),
                sql("CREATE TABLE v(s String)"),
                sql("INSERT INTO v VALUES ('x')"),
                rows("SELECT s FROM v", &["x"]),
                sql("INSERT INTO v VALUES ('y')"),
                Step::Reopen,
                rows("SELECT s FROM v ORDER BY s", &["x", "y"]),
            ],
        ),
        case(
            "synchronous mutations",
            Capabilities::from(Capability::Mutations),
            BASIC,
            vec![
                sql("CREATE TABLE t(a Int64, b String)"),
                sql("INSERT INTO t VALUES (1, 'x'), (2, 'y'), (3, 'z')"),
                sql("ALTER TABLE t UPDATE b = 'changed' WHERE a = 2"),
                sql("ALTER TABLE t DELETE WHERE a = 1"),
                rows("SELECT a, b FROM t ORDER BY a", &["2|changed", "3|z"]),
                sql("ALTER TABLE t DELETE WHERE 1"),
                sql("INSERT INTO t VALUES (4, 'w')"),
                Step::Reopen,
                rows("SELECT a, b FROM t ORDER BY a", &["4|w"]),
            ],
        ),
        case(
            "ALTER of columns",
            Capabilities::from(Capability::AlterColumns),
            BASIC,
            vec![
                sql("CREATE TABLE t(a Int64, b String, c Int64)"),
                sql("INSERT INTO t VALUES (1, 'x', 10), (2, 'y', 20)"),
                sql("ALTER TABLE t ADD COLUMN d Int64 DEFAULT 7"),
                sql("ALTER TABLE t RENAME COLUMN b TO bb"),
                sql("ALTER TABLE t DROP COLUMN c"),
                sql("INSERT INTO t VALUES (3, 'z', 8)"),
                rows("SELECT a, bb, d FROM t WHERE a = 3", &["3|z|8"]),
                rows("SELECT a FROM t ORDER BY a", &["1", "2", "3"]),
                Step::Reopen,
                rows("SELECT * FROM t WHERE a = 3", &["3|z|8"]),
            ],
        ),
    ];
    all.extend(TYPES.iter().map(|(ty, nullable, values)| {
        type_case(ty, *nullable, values, &format!("v = {}", values[1]))
    }));
    all.extend(TEXT_FILTERED_TYPES.iter().map(|(ty, values)| {
        type_case(
            ty,
            None,
            values,
            &format!("to_string(v) = to_string({})", values[1]),
        )
    }));
    all
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> TempDir {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "coordinator_engine_conformance_{}_{n}_{nanos}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        TempDir(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct TextKind;

impl IndexKind for TextKind {
    fn name(&self) -> &'static str {
        "Text"
    }

    fn requires(&self) -> Capability {
        Capability::TextIndex
    }

    fn validate(&self, _: &TableDef, _: &CreateIndex) -> coordinator::Result<()> {
        Ok(())
    }
}

const HOLD_WAIT: Duration = Duration::from_secs(20);

struct Parked {
    reached: Sender<()>,
    release: Receiver<()>,
}

#[derive(Default)]
struct Parking {
    armed: Mutex<Option<Parked>>,
}

struct ParkingEngine(Arc<Parking>);

struct ParkingTable {
    def: TableDef,
    parking: Arc<Parking>,
}

struct NoRows;

impl ScanCursor for NoRows {
    fn next_row(&mut self) -> coordinator::Result<Option<Row>> {
        Ok(None)
    }
}

impl StorageEngine for ParkingEngine {
    fn name(&self) -> &'static str {
        "Parking"
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities::EMPTY
    }

    fn open_table(
        &self,
        _: &EngineState,
        table: &TableDef,
        _: &[&IndexDef],
    ) -> coordinator::Result<Box<dyn StorageTable>> {
        Ok(Box::new(ParkingTable {
            def: table.clone(),
            parking: Arc::clone(&self.0),
        }))
    }
}

impl StorageTable for ParkingTable {
    fn def(&self) -> &TableDef {
        &self.def
    }

    fn scan<'a>(
        &'a self,
        _: ReadCtx<'a>,
        _: &ScanRequest,
    ) -> coordinator::Result<Box<dyn ScanCursor + 'a>> {
        let armed = self.parking.armed.lock().unwrap().take();
        if let Some(armed) = armed {
            let _ = armed.reached.send(());
            let _ = armed.release.recv_timeout(HOLD_WAIT);
        }
        Ok(Box::new(NoRows))
    }

    fn append(&self, _: ReadCtx<'_>, _: Row) -> coordinator::Result<()> {
        Ok(())
    }
}

fn reference_registry(parking: &Arc<Parking>) -> EngineRegistry {
    let mut registry = builtin_registry();
    registry
        .register_index_kind(Arc::new(TextKind))
        .expect("one Text index kind");
    registry
        .register(Arc::new(ParkingEngine(Arc::clone(parking))))
        .expect("one Parking engine");
    registry
}

fn registry_for(engine: &Arc<dyn StorageEngine>, parking: &Arc<Parking>) -> Arc<EngineRegistry> {
    let mut registry = reference_registry(parking);
    if registry.engine(engine.name()).is_err() {
        registry
            .register(Arc::clone(engine))
            .expect("a new engine name");
    }
    registry
        .set_default(engine.name())
        .expect("the engine is registered");
    Arc::new(registry)
}

#[derive(Debug, PartialEq)]
enum Outcome {
    Rows {
        columns: Vec<String>,
        types: Vec<String>,
        rows: Vec<String>,
    },
    Failed(ErrorCode),
}

type HeldResult = Result<(Outcome, Vec<String>), String>;

struct Db {
    dir: TempDir,
    registry: Arc<EngineRegistry>,

    setup: Option<&'static str>,
    connections: Vec<Option<Box<dyn Engine>>>,

    parking: Arc<Parking>,

    held: Option<(Sender<()>, JoinHandle<HeldResult>)>,
}

impl Db {
    fn new(
        registry: impl FnOnce(&Arc<Parking>) -> Arc<EngineRegistry>,
        setup: Option<&'static str>,
    ) -> Db {
        let parking = Arc::new(Parking::default());
        Db {
            dir: TempDir::new(),
            registry: registry(&parking),
            setup,
            connections: vec![None, None],
            parking,
            held: None,
        }
    }

    fn hold(&mut self, sql: &str) -> Result<(), String> {
        let (reached_tx, reached) = mpsc::channel();
        let (release, release_rx) = mpsc::channel();
        *self.parking.armed.lock().unwrap() = Some(Parked {
            reached: reached_tx,
            release: release_rx,
        });
        let (path, registry, setup, query) = (
            self.dir.0.clone(),
            Arc::clone(&self.registry),
            self.setup,
            sql.to_string(),
        );
        let reader = std::thread::spawn(move || -> HeldResult {
            let mut db = coordinator_engine::open_with(&path, registry)
                .map_err(|e| format!("open the held connection: {e}"))?;
            db.execute("SET wait_for_mutations = 2")
                .map_err(|e| e.to_string())?;
            if let Some(setup) = setup {
                db.execute(setup).map_err(|e| format!("{setup}: {e}"))?;
            }
            let result = db.query(&query);
            let rendered = match &result {
                Ok(result) => result
                    .rows
                    .iter()
                    .map(|row| row.iter().map(render).collect::<Vec<_>>().join("|"))
                    .collect(),
                Err(_) => Vec::new(),
            };
            Ok((outcome(result, &query), rendered))
        });
        reached
            .recv_timeout(HOLD_WAIT)
            .map_err(|_| format!("{sql}\n    the statement never reached the parking table"))?;
        self.held = Some((release, reader));
        Ok(())
    }

    fn release(&mut self) -> HeldResult {
        let (release, reader) = self.held.take().ok_or("no statement is held")?;
        let _ = release.send(());
        reader
            .join()
            .map_err(|_| "the held statement panicked".to_string())?
    }

    fn connection(&mut self, n: usize) -> Result<&mut Box<dyn Engine>, String> {
        if self.connections[n].is_none() {
            let mut db = coordinator_engine::open_with(&self.dir.0, Arc::clone(&self.registry))
                .map_err(|e| format!("open connection {n}: {e}"))?;
            db.execute("SET wait_for_mutations = 2")
                .map_err(|e| e.to_string())?;
            if let Some(setup) = self.setup {
                db.execute(setup).map_err(|e| format!("{setup}: {e}"))?;
            }
            self.connections[n] = Some(db);
        }
        Ok(self.connections[n].as_mut().expect("opened above"))
    }

    fn close(&mut self) {
        self.connections.iter_mut().for_each(|c| *c = None);
    }

    fn run(&mut self, n: usize, sql: &str) -> Result<Outcome, String> {
        Ok(outcome(self.connection(n)?.query(sql), sql))
    }

    fn rendered(&mut self, sql: &str) -> Result<Vec<String>, String> {
        let result = self
            .connection(0)?
            .query(sql)
            .map_err(|e| format!("{sql}: {e}"))?;
        Ok(result
            .rows
            .iter()
            .map(|row| row.iter().map(render).collect::<Vec<_>>().join("|"))
            .collect())
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        if let Some((release, reader)) = self.held.take() {
            drop(release);
            let _ = reader.join();
        }
    }
}

fn outcome(result: coordinator::Result<QueryResult>, sql: &str) -> Outcome {
    let result = match result {
        Ok(result) => result,
        Err(e) => return Outcome::Failed(e.error_code()),
    };
    let mut rows: Vec<String> = result.rows.iter().map(|row| format!("{row:?}")).collect();
    if !sql.to_uppercase().contains("ORDER BY") {
        rows.sort();
    }
    let types = result.types.iter().map(|t| t.to_string()).collect();
    Outcome::Rows {
        columns: result.columns,
        types,
        rows,
    }
}

fn render(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Int64(n) => n.to_string(),
        Value::UInt64(n) => n.to_string(),
        Value::Float64(f) => f.to_string(),
        Value::String(s) => String::from_utf8_lossy(s).into_owned(),
        other => format!("{other:?}"),
    }
}

fn data_type(name: &str) -> DataType {
    DataType::from_name(name).unwrap_or_else(|e| panic!("a case names the type {name}: {e}"))
}

fn runs_on(case: &Case, engine: &dyn StorageEngine) -> bool {
    let caps = engine.capabilities();
    case.requires.iter().all(|cap| caps.contains(cap))
        && case
            .types
            .iter()
            .all(|ty| engine.stores_type(&data_type(ty)))
}

const PARALLEL: &str = "SET max_workers = 4, merge_min_rows_per_task = 1";

fn run_case(
    engine: &Arc<dyn StorageEngine>,
    case: &Case,
    setup: Option<&'static str>,
) -> Result<(), String> {
    let persistent = engine.capabilities().contains(Capability::Persistence);
    let mut subject = Db::new(|parking| registry_for(engine, parking), setup);
    let mut reference = Db::new(|parking| Arc::new(reference_registry(parking)), None);
    let sorted = engine.capabilities().contains(Capability::SortingKey);
    for (n, step) in case.steps.iter().enumerate() {
        let at = |what: String| format!("step {}: {what}", n + 1);
        let (connection, sql, subject_sql) = match step {
            Step::Reopen if persistent => {
                subject.close();
                reference.close();
                continue;
            }
            Step::Reopen => continue,
            Step::Hold(sql) => {
                reference.hold(sql).map_err(at)?;
                subject.hold(sql).map_err(at)?;
                continue;
            }
            Step::Released(expected) => {
                let (want, rendered) = reference.release().map_err(at)?;
                let (got, _) = subject.release().map_err(at)?;
                if got != want {
                    return Err(at(format!(
                        "the held statement\n    reference: {want:?}\n    {}: {got:?}",
                        engine.name()
                    )));
                }
                if &rendered != expected {
                    let report =
                        format!("the reference gives {rendered:?}, the case expects {expected:?}");
                    return Err(at(format!("the held statement\n    {report}")));
                }
                continue;
            }
            Step::Second(sql) => (1, sql, sql.clone()),
            Step::Keyed(sql, key) if sorted => (0, sql, format!("{sql} ORDER BY {key}")),
            Step::Sql(sql) | Step::Rows(sql, _) | Step::Fails(sql, _) | Step::Keyed(sql, _) => {
                (0, sql, sql.clone())
            }
        };
        let want = reference.run(connection, sql).map_err(at)?;
        let got = subject.run(connection, &subject_sql).map_err(at)?;
        match (step, &want) {
            (Step::Fails(_, code), _) if want != Outcome::Failed(*code) => {
                return Err(at(format!(
                    "{sql}\n    the reference gives {want:?}, the case expects {code}"
                )));
            }
            (
                Step::Sql(_) | Step::Second(_) | Step::Rows(..) | Step::Keyed(..),
                Outcome::Failed(code),
            ) => {
                return Err(at(format!("{sql}\n    the reference fails with {code}")));
            }
            _ => {}
        }
        if got != want {
            return Err(at(format!(
                "{subject_sql}\n    reference: {want:?}\n    {}: {got:?}",
                engine.name()
            )));
        }
        if let Step::Rows(_, expected) = step {
            let rendered = reference.rendered(sql).map_err(at)?;
            if &rendered != expected {
                return Err(at(format!(
                    "{sql}\n    the reference gives {rendered:?}, the case expects {expected:?}"
                )));
            }
        }
    }
    Ok(())
}

fn run_suite(engine: &Arc<dyn StorageEngine>, setup: Option<&'static str>) -> (usize, Vec<String>) {
    let mut ran = 0;
    let mut failures = Vec::new();
    for case in cases().iter().filter(|case| runs_on(case, &**engine)) {
        ran += 1;
        if let Err(report) = run_case(engine, case, setup) {
            failures.push(format!("{} / {}: {report}", engine.name(), case.name));
        }
    }
    (ran, failures)
}

#[test]
fn every_engine_passes_the_suite() {
    let mut failures = Vec::new();
    for engine in engines() {
        let (ran, failed) = run_suite(&engine, None);
        assert!(ran > 0, "no case runs on {}", engine.name());
        failures.extend(failed);
    }
    assert!(
        failures.is_empty(),
        "{} failed case(s):\n\n{}",
        failures.len(),
        failures.join("\n\n")
    );
}

#[test]
fn engines_that_split_scans_pass_the_suite_on_many_threads() {
    let mut failures = Vec::new();
    let splitting: Vec<_> = engines()
        .into_iter()
        .filter(|engine| engine.capabilities().contains(Capability::ParallelScan))
        .collect();
    assert!(
        splitting.len() >= 2,
        "ColumnStore and MemoryStore split their scans"
    );
    for engine in splitting {
        let (ran, failed) = run_suite(&engine, Some(PARALLEL));
        assert!(ran > 0, "no case runs on {}", engine.name());
        failures.extend(
            failed
                .into_iter()
                .map(|report| format!("(parallel) {report}")),
        );
    }
    assert!(
        failures.is_empty(),
        "{} failed case(s):\n\n{}",
        failures.len(),
        failures.join("\n\n")
    );
}

#[test]
fn broken_engines_fail_the_suite() {
    for (i, engine) in broken_engines().iter().enumerate() {
        let (ran, failures) = run_suite(engine, None);
        assert!(ran > 0, "no case runs on broken engine {i}");
        assert!(!failures.is_empty(), "the suite passes broken engine {i}");
    }
}

struct Probe {
    capability: Capability,

    needs: Capabilities,
    sql: &'static str,
}

fn probes() -> Vec<Probe> {
    use Capability::*;
    let probe = |capability, needs: Capabilities, sql| Probe {
        capability,
        needs: needs.with(capability),
        sql,
    };
    vec![
        probe(
            Projection,
            Capabilities::EMPTY,
            "CREATE TABLE x(a Int64, PROJECTION p (SELECT * ORDER BY a))",
        ),
        probe(
            DataSkippingIndex,
            Capabilities::EMPTY,
            "CREATE INDEX i ON t(b) TYPE minmax",
        ),
        probe(
            TextIndex,
            Capabilities::EMPTY,
            "CREATE INDEX i ON t(b) TYPE Text",
        ),
        probe(
            LightweightDelete,
            Capabilities::EMPTY,
            "DELETE FROM t WHERE a = 1",
        ),
        probe(
            LightweightUpdate,
            Capabilities::EMPTY,
            "UPDATE t SET b = 2 WHERE a = 1",
        ),
        probe(
            Mutations,
            Capabilities::EMPTY,
            "ALTER TABLE t DELETE WHERE a = 1",
        ),
        probe(
            Ttl,
            Capabilities::EMPTY,
            "CREATE TABLE x(ts DateTime) TTL ts + INTERVAL 1 DAY",
        ),
        probe(
            SortingKey,
            Capabilities::EMPTY,
            "CREATE TABLE x(a Int64) ORDER BY a",
        ),
        probe(
            Partitioning,
            Capabilities::EMPTY,
            "CREATE TABLE x(a Int64) PARTITION BY a",
        ),
        probe(
            AlterColumns,
            Capabilities::EMPTY,
            "ALTER TABLE t ADD COLUMN c Nullable(Int64)",
        ),
        probe(
            AlterSettings,
            Capabilities::EMPTY,
            "ALTER TABLE t MODIFY SETTING x = 1",
        ),
        probe(FinalRead, Capabilities::EMPTY, "SELECT a FROM t FINAL"),
    ]
}

#[test]
fn every_missing_capability_is_refused_with_its_code_and_the_engine_name() {
    let probes = probes();
    for cap in Capability::ALL
        .into_iter()
        .filter(|cap| cap.refusal_code().is_some())
    {
        assert!(
            probes.iter().any(|p| p.capability == cap),
            "no probe of {cap:?}"
        );
    }
    let mut failures = Vec::new();
    for engine in engines() {
        let caps = engine.capabilities();
        let named = engine.name();
        let mut check = |sql: &str, code: ErrorCode| {
            let mut db =
                coordinator_engine::open_in_memory_with(registry_for(&engine, &Arc::default()))
                    .expect("open in memory");
            db.execute("CREATE TABLE t(a Int64, b String)")
                .expect("the probe table");
            match db.execute(sql) {
                Ok(()) => failures.push(format!(
                    "{}: {sql}: succeeded, {code} expected",
                    engine.name()
                )),

                Err(e)
                    if e.error_code() != code
                        || !(e.message().contains(named)
                            || e.message().starts_with("DELETE query is not supported")) =>
                {
                    failures.push(format!(
                        "{}: {sql}: {e}, {code} naming the engine expected",
                        engine.name()
                    ));
                }
                Err(_) => {}
            }
        };
        for probe in probes.iter().filter(|p| !caps.contains(p.capability)) {
            let first = Capability::ALL
                .into_iter()
                .find(|c| probe.needs.contains(*c) && !caps.contains(*c));
            let code = first
                .and_then(Capability::refusal_code)
                .expect("a missing capability with a code");
            check(probe.sql, code);
        }
        let stored = TYPES
            .iter()
            .map(|(ty, _, _)| ty)
            .chain(TEXT_FILTERED_TYPES.iter().map(|(ty, _)| ty));
        for ty in stored.filter(|ty| !engine.stores_type(&data_type(ty))) {
            check(
                &format!("CREATE TABLE x(a {ty})"),
                ErrorCode::ColumnTypeNotSupportedByEngine,
            );
        }
    }
    assert!(
        failures.is_empty(),
        "wrong refusals:\n  {}",
        failures.join("\n  ")
    );
}
