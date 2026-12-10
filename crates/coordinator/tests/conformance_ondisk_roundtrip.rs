mod conformance;
use conformance::*;

// A file-backed connection is opened DIRECTLY (the harness `mem()` is in-memory only);
// the harness assert helpers all take `&mut Connection`, so they work on it unchanged.
use coordinator::{Connection, ErrorCode, Value};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

// ---------------------------------------------------------------------------
// Temp-file harness: a unique on-disk path per test, cleaned up even on panic.
// ---------------------------------------------------------------------------

/**
 * An RAII guard over a unique temporary database directory. Every test gets its own
 * (isolated + idempotent), and `Drop` deletes it with everything in it — so cleanup
 * happens even when an assertion panics and nothing is left behind in the temp dir.
 */
struct TempDb {
    path: PathBuf,
}

impl TempDb {
    /**
     * Build a fresh, unique path under the system temp dir and remove any stale
     * directory a previous crashed run might have left at the same name. Uniqueness
     * combines the process id, a per-process atomic counter, and a nanosecond
     * timestamp so parallel test threads never collide.
     */
    fn new() -> TempDb {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let mut path = std::env::temp_dir();
        path.push(format!("coordinator_conf_{pid}_{n}_{nanos}"));
        let db = TempDb { path };
        db.remove_all();
        db
    }

    /**
     * Open (or reopen) a file-backed connection to this path, panicking with context
     * on failure so a test body can use it unwrapped.
     */
    fn open(&self) -> Connection {
        let path: &Path = &self.path;
        let mut db = Connection::open(path)
            .unwrap_or_else(|e| panic!("Connection::open failed for {path:?}: {e:?}"));
        db.execute("SET wait_for_mutations = 2").unwrap();
        db
    }

    /** Delete the database directory and everything in it; a missing one is not an error. */
    fn remove_all(&self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        self.remove_all();
    }
}

// ---------------------------------------------------------------------------
// Basic persistence: schema + data survive close and reopen.
// ---------------------------------------------------------------------------

#[test]
fn basic_persist_schema_and_data() {
    let tmp = TempDb::new();
    {
        let mut db = tmp.open();
        exec(&mut db, "CREATE TABLE t(a Int64 NULL,  b String NULL)");
        exec(&mut db, "INSERT INTO t VALUES (1, 'x'), (2, 'y')");
        // Sanity within the same connection before it is closed.
        assert_rows(
            &mut db,
            "SELECT a, b FROM t ORDER BY a",
            &[vec![int(1), text("x")], vec![int(2), text("y")]],
        );
    } // the connection is dropped here (closed)

    // Reopen the SAME path: both the schema and the rows must have survived.
    let mut db = tmp.open();
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a",
        &[vec![int(1), text("x")], vec![int(2), text("y")]],
    );
}

#[test]
fn projection_generations_survive_schema_changes_and_reopen() {
    let tmp = TempDb::new();
    let coverage =
        "SELECT projection_names FROM system.data_parts WHERE table_name = 't' AND is_active = 1";
    {
        let mut db = tmp.open();
        exec(
            &mut db,
            "CREATE TABLE t (id UInt64, k UInt32, v Int32, PROJECTION k (SELECT * ORDER BY k)) ENGINE = MergeColumns ORDER BY id",
        );
        exec(&mut db, "INSERT INTO t VALUES (1, 2, -3), (2, 2, 5)");
        exec(
            &mut db,
            "CHANGE TABLE t ADD PROJECTION totals (SELECT k, sum(v) GROUP BY k)",
        );
        assert_scalar(&mut db, coverage, Value::Array(vec![text("k")].into()));
        exec(&mut db, "CHANGE TABLE t REALIZE PROJECTION totals");
        exec(&mut db, "CHANGE TABLE t RENAME COLUMN k TO bucket");
        assert_exec_error(
            &mut db,
            "CHANGE TABLE t DROP COLUMN bucket",
            ErrorCode::DependentObjectsExist,
        );
        exec(&mut db, "CHANGE TABLE t MODIFY COLUMN v Int64");
    }
    let mut db = tmp.open();
    let shown = query(&mut db, "SHOW CREATE TABLE t");
    let sql = std::str::from_utf8(shown.rows[0][0].as_bytes().unwrap()).unwrap();
    assert!(sql.contains("PROJECTION `k` (SELECT * ORDER BY `bucket`)"));
    assert!(sql.contains("PROJECTION `totals` (SELECT `bucket`, sum(`v`) GROUP BY `bucket`)"));
    assert_scalar(
        &mut db,
        coverage,
        Value::Array(vec![text("k"), text("totals")].into()),
    );
    assert_rows(
        &mut db,
        "SELECT bucket, sum(v) FROM t GROUP BY bucket",
        &[vec![int(2), int(2)]],
    );
    exec(
        &mut db,
        "CHANGE TABLE t DROP PROJECTION totals, ADD PROJECTION totals (SELECT bucket, min(v) GROUP BY bucket)",
    );
    assert_scalar(&mut db, coverage, Value::Array(vec![text("k")].into()));
    exec(&mut db, "CHANGE TABLE t REALIZE PROJECTION totals");
    assert_rows(
        &mut db,
        "SELECT bucket, min(v) FROM t GROUP BY bucket",
        &[vec![int(2), int(-3)]],
    );
}

/** Roll up a finer projection together with base rows written before the declaration. */
#[test]
fn aggregate_projection_merges_covered_and_uncovered_parts() {
    let tmp = TempDb::new();
    let mut db = tmp.open();
    exec(
        &mut db,
        "CREATE TABLE t (id UInt64, k UInt8, tag UInt8, v Int32, n Nullable(Int8)) ENGINE = MergeColumns ORDER BY id",
    );
    exec(&mut db, "INSERT INTO t VALUES (9000, 0, 2, -11, 3)");
    exec(
        &mut db,
        "CHANGE TABLE t ADD PROJECTION totals (SELECT tag, k, min(v), sum(v), count(*), max(v), count(n) GROUP BY tag, k)",
    );
    exec(&mut db, "SYSTEM STOP MERGES t");
    exec(
        &mut db,
        "INSERT INTO t SELECT number, number % 2, number % 4, to_int32(number) - 4096, NULL FROM numbers(8192)",
    );

    let sql = "SELECT k, count(n), max(v), sum(v), min(v), count(*) FROM t WHERE k IN (0, 1) GROUP BY k HAVING count(*) > 100 ORDER BY k";
    let explanation = query(&mut db, &format!("EXPLAIN {sql}"));
    let lines = explanation
        .rows
        .iter()
        .map(|row| std::str::from_utf8(row[0].as_bytes().unwrap()).unwrap())
        .collect::<Vec<_>>();
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("Projection t.totals: ")),
        "{lines:?}"
    );
    assert!(
        lines.iter().any(|line| line.starts_with("Base layout t: ")),
        "{lines:?}"
    );
    assert_rows(
        &mut db,
        sql,
        &[
            vec![int(0), int(1), int(4094), int(-4107), int(-4096), int(4097)],
            vec![int(1), int(0), int(4095), int(0), int(-4095), int(4096)],
        ],
    );
}

/** Keep exact ties and key-range intersections when only one part has alternate addresses. */
#[test]
fn ordered_projection_uses_addresses_for_ranges_and_bounded_sorts() {
    let tmp = TempDb::new();
    let mut db = tmp.open();
    exec(
        &mut db,
        "CREATE TABLE t (id UInt64, score UInt64) ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 256",
    );
    exec(&mut db, "INSERT INTO t VALUES (50000, 65536), (50001, 1)");
    exec(
        &mut db,
        "CHANGE TABLE t ADD PROJECTION by_score (SELECT * ORDER BY score)",
    );
    exec(&mut db, "SYSTEM STOP MERGES t");
    exec(
        &mut db,
        "INSERT INTO t SELECT number, 65535 - CAST(floor(number / 2) AS UInt64) FROM numbers(16384)",
    );

    let bounded = "SELECT id FROM t ORDER BY score DESC LIMIT 2 OFFSET 1";
    let explanation = query(&mut db, &format!("EXPLAIN {bounded}"));
    assert!(
        explanation.rows.iter().any(|row| row[0]
            .as_bytes()
            .unwrap()
            .starts_with(b"Projection t.by_score: ")),
        "{:?}",
        explanation.rows
    );
    for workers in [1, 4] {
        exec(
            &mut db,
            &format!("SET max_workers = {workers}, merge_min_rows_per_task = 256"),
        );
        assert_rows(&mut db, bounded, &[vec![int(0)], vec![int(1)]]);
        assert_rows(
            &mut db,
            "SELECT id FROM t ORDER BY score LIMIT 2 OFFSET 1",
            &[vec![int(16382)], vec![int(16383)]],
        );
        assert_rows(
            &mut db,
            "SELECT id FROM t WHERE id >= 3071 AND score = 64000 ORDER BY id",
            &[vec![int(3071)]],
        );
    }
}

#[test]
fn empty_table_schema_survives_reopen() {
    let tmp = TempDb::new();
    {
        let mut db = tmp.open();
        exec(&mut db, "CREATE TABLE t(a Int64 NULL,  b String NULL)");
    }

    // The schema persists even with no rows: the columns come back and the table is

    let mut db = tmp.open();
    assert_columns(&mut db, "SELECT a, b FROM t", &["a", "b"]);
    assert_scalar(&mut db, "SELECT count(*) FROM t", int(0));
}

#[test]
fn multiple_tables_persist_across_reopen() {
    let tmp = TempDb::new();
    {
        let mut db = tmp.open();
        exec(&mut db, "CREATE TABLE a(x Int64 NULL)");
        exec(&mut db, "CREATE TABLE b(y String NULL)");
        exec(&mut db, "INSERT INTO a VALUES (10), (20)");
        exec(&mut db, "INSERT INTO b VALUES ('p'), ('q')");
    }

    let mut db = tmp.open();
    assert_rows(
        &mut db,
        "SELECT x FROM a ORDER BY x",
        &[vec![int(10)], vec![int(20)]],
    );
    assert_rows(
        &mut db,
        "SELECT y FROM b ORDER BY y",
        &[vec![text("p")], vec![text("q")]],
    );
}

// ---------------------------------------------------------------------------
// Value fidelity: every value and column type round-trips exactly across a reopen.
// ---------------------------------------------------------------------------

#[test]
fn value_fidelity_of_every_value_kind_survives_reopen() {
    let tmp = TempDb::new();
    {
        let mut db = tmp.open();
        exec(
            &mut db,
            "CREATE TABLE t(i Int64 NULL,  r Float64 NULL,  tx String NULL,  b String NULL,  n Int64 NULL)",
        );
        exec(
            &mut db,
            "INSERT INTO t VALUES (42, 3.5, 'hello', x'00ff10', NULL)",
        );
    }

    let mut db = tmp.open();
    // Values round-trip exactly (an integer never matches a float).
    assert_rows(
        &mut db,
        "SELECT i, r, tx, b, n FROM t",
        &[vec![
            int(42),
            real(3.5),
            text("hello"),
            blob(&[0x00, 0xff, 0x10]),
            null(),
        ]],
    );
    // And the column types come back with the schema.
    assert_types(
        &mut db,
        "SELECT i, r, tx, b, n FROM t",
        &[
            "Nullable(Int64)",
            "Nullable(Float64)",
            "Nullable(String)",
            "Nullable(String)",
            "Nullable(Int64)",
        ],
    );
}

#[test]
fn blob_bytes_survive_reopen_including_zero() {
    let tmp = TempDb::new();
    // A string spanning 0x00 and 0xFF: catches any C-string-style truncation at the NUL
    // or sign-handling slip in the length-and-bytes write/read path.
    let bytes: &[u8] = &[0x00, 0x01, 0x7f, 0x80, 0xfe, 0xff];
    {
        let mut db = tmp.open();
        exec(&mut db, "CREATE TABLE t(b String NULL)");
        exec(&mut db, "INSERT INTO t VALUES (x'00017f80feff')");
    }

    let mut db = tmp.open();
    assert_rows(&mut db, "SELECT b FROM t", &[vec![blob(bytes)]]);
    assert_types(&mut db, "SELECT b FROM t", &["Nullable(String)"]);
}

#[test]
fn real_value_survives_reopen_exactly() {
    let tmp = TempDb::new();
    // The closest f64 to pi (full mantissa). A Float64 column stores the 8 IEEE-754
    // bytes, so the exact bits must round-trip — hence an EXACT compare (value_eq uses
    // f64::total_cmp), not an approximate one.
    {
        let mut db = tmp.open();
        exec(&mut db, "CREATE TABLE t(r Float64 NULL)");
        exec(&mut db, "INSERT INTO t VALUES (3.141592653589793)");
    }

    let mut db = tmp.open();
    assert_rows(
        &mut db,
        "SELECT r FROM t",
        &[vec![real(std::f64::consts::PI)]],
    );
    assert_types(&mut db, "SELECT r FROM t", &["Nullable(Float64)"]);
}

#[test]
fn integer_type_bounds_survive_reopen() {
    let tmp = TempDb::new();
    // Each integer type is stored in its own fixed width, so a bug confined to one width
    // (a truncation, a sign slip, a wrong byte order) would round-trip the others fine.
    // One row holds every type's minimum and one its maximum, and every value AND its
    // column type must survive the reopen.
    {
        let mut db = tmp.open();
        exec(
            &mut db,
            "CREATE TABLE t(k Int64 NULL,  i8 Int8,  i16 Int16,  i32 Int32,  i64 Int64,  \
             u8 UInt8,  u16 UInt16,  u32 UInt32,  u64 UInt64)",
        );
        exec(
            &mut db,
            "INSERT INTO t VALUES \
             (0, -128, -32768, -2147483648, -9223372036854775808, 0, 0, 0, 0), \
             (1, 127, 32767, 2147483647, 9223372036854775807, 255, 65535, 4294967295, 18446744073709551615)",
        );
    }

    let mut db = tmp.open();
    assert_rows(
        &mut db,
        "SELECT i8, i16, i32, i64, u8, u16, u32, u64 FROM t ORDER BY k",
        &[
            vec![
                int(i64::from(i8::MIN)),
                int(i64::from(i16::MIN)),
                int(i64::from(i32::MIN)),
                int(i64::MIN),
                int(0),
                int(0),
                int(0),
                int(0),
            ],
            vec![
                int(i64::from(i8::MAX)),
                int(i64::from(i16::MAX)),
                int(i64::from(i32::MAX)),
                int(i64::MAX),
                int(i64::from(u8::MAX)),
                int(i64::from(u16::MAX)),
                int(i64::from(u32::MAX)),
                uint(u64::MAX),
            ],
        ],
    );
    assert_types(
        &mut db,
        "SELECT i8, i16, i32, i64, u8, u16, u32, u64 FROM t",
        &[
            "Int8", "Int16", "Int32", "Int64", "UInt8", "UInt16", "UInt32", "UInt64",
        ],
    );
}

#[test]
fn real_boundary_values_survive_reopen() {
    let tmp = TempDb::new();
    // A Float64 column stores the 8 IEEE-754 bytes, so the exact bit pattern must
    // round-trip for negatives, extreme magnitudes, and a
    // denormal — value_eq compares via f64::total_cmp, so this is an EXACT bit check.
    // Each literal is formatted with Rust's shortest round-trippable Debug form, which
    // parses back to the identical f64 under IEEE round-to-nearest.
    let values: &[f64] = &[
        -1.5,
        2.25,
        1.0e308,                  // near f64::MAX magnitude
        5.0e-324,                 // smallest positive subnormal double
        -2.2250738585072014e-308, // -DBL_MIN (smallest-magnitude negative normal)
        -3.141592653589793e-10,
    ];

    {
        let mut db = tmp.open();
        exec(&mut db, "CREATE TABLE t(k Int64 NULL,  v Float64 NULL)");
        let tuples: Vec<String> = values
            .iter()
            .enumerate()
            .map(|(k, v)| format!("({k}, {v:?})"))
            .collect();
        exec(
            &mut db,
            &format!("INSERT INTO t VALUES {}", tuples.join(", ")),
        );
    }

    let mut db = tmp.open();
    let expected: Vec<Vec<Value>> = values.iter().map(|&v| vec![real(v)]).collect();
    assert_rows(&mut db, "SELECT v FROM t ORDER BY k", &expected);
    assert_types(&mut db, "SELECT v FROM t", &["Nullable(Float64)"]);
}

#[test]
fn negative_zero_real_survives_reopen() {
    let tmp = TempDb::new();
    // IEEE-754 distinguishes -0.0 from +0.0 by the sign bit, and a Float64 column stores
    // all 8 bytes, so the sign of zero must survive the reopen (value_eq via f64::total_cmp
    // treats -0.0 and +0.0 as DISTINCT). Isolated in its own test so a sign-of-zero
    // discrepancy is pinpointed rather than masked among the other real boundaries.
    {
        let mut db = tmp.open();
        exec(&mut db, "CREATE TABLE t(v Float64 NULL)");
        exec(&mut db, "INSERT INTO t VALUES (-0.0)");
    }

    let mut db = tmp.open();
    assert_rows(&mut db, "SELECT v FROM t", &[vec![real(-0.0)]]);
    assert_types(&mut db, "SELECT v FROM t", &["Nullable(Float64)"]);
}

// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Statements: a committed one persists; a failed one leaves no trace.
// ---------------------------------------------------------------------------

#[test]
fn committed_statements_persist_across_reopen() {
    let tmp = TempDb::new();
    {
        let mut db = tmp.open();
        exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
        exec(&mut db, "INSERT INTO t VALUES (10)");
        exec(&mut db, "INSERT INTO t VALUES (20)");
    }

    let mut db = tmp.open();
    assert_rows_unordered(&mut db, "SELECT a FROM t", &[vec![int(10)], vec![int(20)]]);
}

#[test]
fn failed_create_table_as_select_absent_after_reopen() {
    let tmp = TempDb::new();
    {
        let mut db = tmp.open();
        exec(&mut db, "CREATE TABLE kept(a Int64 NULL)");
        exec(&mut db, "INSERT INTO kept VALUES (1)");
        // The table exists once its first row is written; the second row fails.
        assert_exec_error(
            &mut db,
            "CREATE TABLE gone AS SELECT 10 % y AS x FROM (SELECT 2 AS y UNION ALL SELECT 0)",
            ErrorCode::IllegalDivision,
        );
        // Within the connection the failed table is not in the schema...
        assert_query_error(&mut db, "SELECT x FROM gone", ErrorCode::UnknownTable);
        // ...and the table created before it is untouched.
        assert_rows(&mut db, "SELECT a FROM kept", &[vec![int(1)]]);
    }

    // is still absent and the pre-existing one still present. This exercises the undo of
    // a schema change, not just of row data.
    let mut db = tmp.open();
    assert_query_error(&mut db, "SELECT x FROM gone", ErrorCode::UnknownTable);
    assert_rows(&mut db, "SELECT a FROM kept", &[vec![int(1)]]);
}

// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// UPDATE / DELETE also persist across reopen (the write path both ways).
// ---------------------------------------------------------------------------

#[test]
fn update_persists_across_reopen() {
    let tmp = TempDb::new();
    {
        let mut db = tmp.open();
        exec(&mut db, "CREATE TABLE t(a Int64 NULL,  b String NULL)");
        exec(&mut db, "INSERT INTO t VALUES (1, 'old'), (2, 'keep')");
        exec(&mut db, "CHANGE TABLE t UPDATE b = 'new' WHERE a = 1");
    }

    let mut db = tmp.open();
    assert_rows(
        &mut db,
        "SELECT a, b FROM t ORDER BY a",
        &[vec![int(1), text("new")], vec![int(2), text("keep")]],
    );
}

#[test]
fn delete_persists_across_reopen() {
    let tmp = TempDb::new();
    {
        let mut db = tmp.open();
        exec(&mut db, "CREATE TABLE t(a Int64 NULL)");
        exec(&mut db, "INSERT INTO t VALUES (1), (2), (3)");
        exec(&mut db, "CHANGE TABLE t DELETE WHERE a = 2");
    }

    let mut db = tmp.open();
    assert_rows_unordered(&mut db, "SELECT a FROM t", &[vec![int(1)], vec![int(3)]]);
}
