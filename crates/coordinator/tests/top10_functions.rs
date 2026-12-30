/*!
 * End-to-end SQL integration suite covering the top-10 analytical function families across
 * both `MemoryStore` and `ColumnStore` tables:
 *
 * 1. `regex_replace` / `regexp_replace`
 * 2. `date_trunc`
 * 3. `EXTRACT(field FROM dt)` / `date_part` / `extract`
 * 4. `parse_datetime` / `strptime` / `parse_datetime_or_null`
 * 5. `split_part`
 * 6. `bool_and` / `every` / `bool_or`
 * 7. `json_agg` / `json_object_agg`
 * 8. `json_build_object` (`json_object`) / `json_build_array` (`json_array`)
 * 9. `json_set` / `json_remove`
 * 10. `unnest` / `json_each` / `json_array_elements` (standalone and `LATERAL`)
 * 11. `system.sql_functions` and `system.source_functions` catalog introspection
 */

mod conformance;
use conformance::*;

use coordinator::{Connection, DataType, ErrorCode, Value};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

/** A unique disk-backed database directory under `temp_dir`, cleaned up on drop. */
struct TempDb {
    path: PathBuf,
}

impl TempDb {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let mut path = std::env::temp_dir();
        path.push(format!(
            "coordinator_top10_{tag}_{}_{n}",
            std::process::id()
        ));
        let db = Self { path };
        let _ = std::fs::remove_dir_all(&db.path);
        db
    }

    fn open(&self) -> Connection {
        let mut db =
            Connection::open(&self.path).unwrap_or_else(|e| panic!("open {:?}: {e:?}", self.path));
        db.execute("SET wait_for_mutations = 2")
            .expect("set synchronous mutations");
        db
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/** Storage engine configurations exercised by every table-backed test. */
const ENGINES: &[(&str, &str)] = &[
    ("memory", "ENGINE = MemoryStore"),
    ("columnstore", "ENGINE = ColumnStore ORDER BY id"),
];

/** Run `body` once against a `MemoryStore` table and once against a `ColumnStore` table. */
fn for_both_engines(tag: &str, mut body: impl FnMut(&mut Connection, &str, &str)) {
    for &(label, engine_clause) in ENGINES {
        let dir = TempDb::new(&format!("{tag}_{label}"));
        let mut db = dir.open();
        body(&mut db, label, engine_clause);
    }
}

/** Assert a single-row, single-column `Nullable(Bool)` result matches `expected`. */
fn assert_nullable_bool(db: &mut Connection, sql: &str, expected: Option<bool>) {
    let qr = query(db, sql);
    assert_eq!(
        qr.rows.len(),
        1,
        "expected 1 row for `{sql}`, got {:?}",
        qr.rows
    );
    assert_eq!(
        qr.rows[0].len(),
        1,
        "expected 1 column for `{sql}`, got {:?}",
        qr.rows[0]
    );
    assert_eq!(
        qr.types[0],
        DataType::Bool.make_nullable(),
        "expected Nullable(Bool) for `{sql}`, got {:?}",
        qr.types[0]
    );
    let want = match expected {
        None => Value::Null,
        Some(false) => Value::UInt64(0),
        Some(true) => Value::UInt64(1),
    };
    assert_eq!(qr.rows[0][0], want, "unexpected bool value for `{sql}`");
}

/** Execute a scalar query and return its string text (or `None` for SQL `NULL`). */
fn scalar_text(db: &mut Connection, sql: &str) -> Option<String> {
    let qr = query(db, sql);
    assert_eq!(qr.rows.len(), 1, "expected 1 row for `{sql}`");
    assert_eq!(qr.rows[0].len(), 1, "expected 1 column for `{sql}`");
    match &qr.rows[0][0] {
        Value::Null => None,
        Value::String(bytes) => Some(String::from_utf8(bytes.to_vec()).expect("valid UTF-8")),
        other => panic!("expected String or Null for `{sql}`, got {other:?}"),
    }
}

// ===========================================================================
// 1. regex_replace & regexp_replace
// ===========================================================================

#[test]
fn regex_replace_flags_backreferences_zero_length_and_errors() {
    let mut db = mem();

    // Global replacement by default on both canonical name and alias.
    assert_scalar(
        &mut db,
        r"SELECT regex_replace('a1b22c333', '\d+', '#')",
        text("a#b#c#"),
    );
    assert_scalar(
        &mut db,
        r"SELECT regexp_replace('a1b22c333', '\d+', '#')",
        text("a#b#c#"),
    );

    // Backreferences: \1, $1, ${1}, $0, \0, \\, $$, and out-of-range group.
    // Note: SQL string literals interpret \0 as NUL and \\ as \, so double-escape them.
    assert_scalar(
        &mut db,
        r"SELECT regex_replace('2026-12-27', '(\d{4})-(\d{2})-(\d{2})', '\\3/$2/${1}|$0|\\0|\\\\|$$|${9}')",
        text(r"27/12/2026|2026-12-27|2026-12-27|\|$|"),
    );

    // Flags: 'i', 'm', 's', 'g', '1' (first only), and 'c' (case-sensitive override).
    assert_scalar(
        &mut db,
        "SELECT regex_replace('Foo foo FOO', 'foo', 'bar', 'i')",
        text("bar bar bar"),
    );
    assert_scalar(
        &mut db,
        "SELECT regex_replace('Foo foo FOO', 'foo', 'bar', 'ic')",
        text("Foo bar FOO"),
    );
    assert_scalar(
        &mut db,
        "SELECT regex_replace('alpha\nbeta', '^', '> ', 'm')",
        text("> alpha\n> beta"),
    );
    assert_scalar(
        &mut db,
        "SELECT regex_replace('alpha\nbeta', '$', '!', 'm')",
        text("alpha!\nbeta!"),
    );
    assert_scalar(
        &mut db,
        "SELECT regex_replace('a\nb', 'a.b', 'X', 's')",
        text("X"),
    );
    assert_scalar(
        &mut db,
        "SELECT regex_replace('a\nb', 'a.b', 'X')",
        text("a\nb"),
    );
    assert_scalar(
        &mut db,
        r"SELECT regexp_replace('a1b22c333', '\d+', '#', '1')",
        text("a#b22c333"),
    );
    assert_scalar(
        &mut db,
        r"SELECT regex_replace('a1b22c333', '\d+', '#', '1g')",
        text("a#b#c#"),
    );
    assert_scalar(
        &mut db,
        r"SELECT regex_replace('a1b22c333', '\d+', '#', 'g1')",
        text("a#b22c333"),
    );

    // Zero-length matches: ^, $, a*, and empty pattern (including multibyte UTF-8).
    assert_scalar(
        &mut db,
        "SELECT regex_replace('hello', '^', 'pre-')",
        text("pre-hello"),
    );
    assert_scalar(
        &mut db,
        "SELECT regex_replace('hello', '$', '-suf')",
        text("hello-suf"),
    );
    assert_scalar(
        &mut db,
        "SELECT regex_replace('bab', 'a*', '-')",
        text("-b--b-"),
    );
    assert_scalar(
        &mut db,
        "SELECT regex_replace('éa', '', '|')",
        text("|é|a|"),
    );

    // NULL propagation across all positions.
    assert_scalar(&mut db, "SELECT regex_replace(NULL, 'a', 'b')", null());
    assert_scalar(&mut db, "SELECT regex_replace('abc', NULL, 'b')", null());
    assert_scalar(&mut db, "SELECT regex_replace('abc', 'a', NULL)", null());
    assert_scalar(
        &mut db,
        "SELECT regex_replace('abc', 'a', 'b', NULL)",
        null(),
    );

    // Error handling: invalid regex and invalid flag.
    assert_query_error(
        &mut db,
        "SELECT regex_replace('abc', '[unclosed', 'x')",
        ErrorCode::InvalidArgument,
    );
    assert_query_error(
        &mut db,
        "SELECT regexp_replace('abc', 'a', 'b', 'z')",
        ErrorCode::InvalidArgument,
    );
}

#[test]
fn regex_replace_tables_dynamic_columns_and_vectorized_block_path() {
    for_both_engines("regex_replace", |db, label, engine| {
        exec(
            db,
            &format!(
                "CREATE TABLE dyn_rx(id Int64, s Nullable(String), pat String, repl String) {engine}"
            ),
        );
        exec(
            db,
            r"INSERT INTO dyn_rx VALUES
                (1, 'user-42-ok', '(\w+)-(\d+)-(\w+)', '$3:$1(\2)'),
                (2, 'AbC 123', '[a-z]+', 'W'),
                (3, NULL, '\d+', 'X')",
        );
        assert_rows(
            db,
            "SELECT id, regex_replace(s, pat, repl), regexp_replace(s, pat, repl, 'i') \
             FROM dyn_rx ORDER BY id",
            &[
                vec![int(1), text("ok:user(42)"), text("ok:user(42)")],
                vec![int(2), text("AWC 123"), text("W 123")],
                vec![int(3), null(), null()],
            ],
        );

        // Dynamic invalid regex column triggers ErrorCode::InvalidArgument at runtime.
        exec(
            db,
            &format!("CREATE TABLE bad_rx(id Int64, s String, pat String) {engine}"),
        );
        exec(db, "INSERT INTO bad_rx VALUES (1, 'abc', '(unclosed')");
        assert_query_error(
            db,
            "SELECT regex_replace(s, pat, 'x') FROM bad_rx",
            ErrorCode::InvalidArgument,
        );

        // >256 rows exercises the vectorized `replace_block` fast path (threshold >= 128).
        exec(
            db,
            &format!("CREATE TABLE bulk_rx(id Int64, payload String) {engine}"),
        );
        exec(
            db,
            "INSERT INTO bulk_rx \
             SELECT to_int64(number) AS id, \
                    concat('Item_', to_string(number), '_Code_', to_string(number % 7)) \
             FROM numbers(320)",
        );
        assert_rows(
            db,
            r"SELECT count(),
                     min(regex_replace(payload, 'Item_(\d+)_Code_(\d+)', '$2:$1')),
                     max(regexp_replace(payload, 'item_(\d+)', 'ID-\1', 'i1'))
              FROM bulk_rx",
            &[vec![uint(320), text("0:0"), text("ID-9_Code_2")]],
        );
        // Spot-check first, middle, and last rows from the block path.
        assert_rows(
            db,
            r"SELECT id, regex_replace(payload, '\d+', '#'), regexp_replace(payload, '\d+', '#', '1')
              FROM bulk_rx WHERE id IN (0, 150, 319) ORDER BY id",
            &[
                vec![int(0), text("Item_#_Code_#"), text("Item_#_Code_0")],
                vec![int(150), text("Item_#_Code_#"), text("Item_#_Code_3")],
                vec![int(319), text("Item_#_Code_#"), text("Item_#_Code_4")],
            ],
        );
        let _ = label;
    });
}

// ===========================================================================
// 2. date_trunc
// ===========================================================================

#[test]
fn date_trunc_all_units_types_timezones_and_errors() {
    let mut db = mem();

    // All 14 units on DateTime64(9) / DateTime64(6) / DateTime64(3) / DateTime / Date / Date32.
    // 2026-04-19 is a Sunday, so ISO Monday week start is 2026-04-13.
    let ts9 = "to_datetime64('2026-04-19 14:35:22.123456789', 9)";
    let expected_units = [
        ("nanosecond", "2026-04-19 14:35:22.123456789"),
        ("microsecond", "2026-04-19 14:35:22.123456000"),
        ("millisecond", "2026-04-19 14:35:22.123000000"),
        ("second", "2026-04-19 14:35:22.000000000"),
        ("minute", "2026-04-19 14:35:00.000000000"),
        ("hour", "2026-04-19 14:00:00.000000000"),
        ("day", "2026-04-19 00:00:00.000000000"),
        ("week", "2026-04-13 00:00:00.000000000"),
        ("month", "2026-04-01 00:00:00.000000000"),
        ("quarter", "2026-04-01 00:00:00.000000000"),
        ("year", "2026-01-01 00:00:00.000000000"),
        ("decade", "2020-01-01 00:00:00.000000000"),
        ("century", "2001-01-01 00:00:00.000000000"),
        ("millennium", "2001-01-01 00:00:00.000000000"),
    ];
    for (unit, want) in expected_units {
        assert_scalar(
            &mut db,
            &format!("SELECT to_string(date_trunc('{unit}', {ts9}))"),
            text(want),
        );
    }

    // Verify Date, Date32, DateTime, DateTime64(3), DateTime64(6) preserve their type family.
    assert_eq!(
        eval_type("date_trunc('week', to_date('2026-04-19'))"),
        "Date"
    );
    assert_eq!(
        eval_type("date_trunc('quarter', to_date32('2026-08-15'))"),
        "Date32"
    );
    assert_eq!(
        eval_type("date_trunc('hour', to_datetime('2026-04-19 14:35:22'))"),
        "DateTime"
    );
    assert_eq!(
        eval_type("date_trunc('second', to_datetime64('2026-04-19 14:35:22.456', 3))"),
        "DateTime64(3)"
    );
    assert_eq!(
        eval_type("date_trunc('millisecond', to_datetime64('2026-04-19 14:35:22.456789', 6))"),
        "DateTime64(6)"
    );

    assert_rows(
        &mut db,
        "SELECT to_string(date_trunc('week', to_date('2026-04-19'))),
                to_string(date_trunc('week', to_date('2026-04-13'))),
                to_string(date_trunc('quarter', to_date32('2026-08-15'))),
                to_string(date_trunc('century', to_date32('1999-12-31'))),
                to_string(date_trunc('millennium', to_date32('2000-12-31'))),
                to_string(date_trunc('millisecond', to_datetime64('2026-04-19 14:35:22.456789', 6))),
                to_string(date_trunc('minute', to_datetime('2026-04-19 14:35:22')))",
        &[vec![
            text("2026-04-13"),
            text("2026-04-13"),
            text("2026-07-01"),
            text("1901-01-01"),
            text("1001-01-01"),
            text("2026-04-19 14:35:22.456000"),
            text("2026-04-19 14:35:00"),
        ]],
    );

    // Explicit timezone argument: 2026-04-19 02:30:00 UTC is 2026-04-18 22:30:00 EDT (-04:00).
    assert_eq!(
        eval_type("date_trunc('day', to_datetime('2026-04-19 02:30:00'), 'America/New_York')"),
        "DateTime('America/New_York')"
    );
    assert_rows(
        &mut db,
        "SELECT to_string(date_trunc('day', to_datetime('2026-04-19 02:30:00'), 'America/New_York')),
                to_string(date_trunc('day', to_datetime('2026-04-19 02:30:00'), 'UTC')),
                to_string(date_trunc('day', to_datetime64('2026-04-19 02:30:45.987', 3), 'America/New_York'))",
        &[vec![
            text("2026-04-18 00:00:00"),
            text("2026-04-19 00:00:00"),
            text("2026-04-18 00:00:00.000"),
        ]],
    );

    // NULL propagation and invalid unit error.
    assert_scalar(&mut db, "SELECT date_trunc('day', NULL)", null());
    assert_scalar(
        &mut db,
        "SELECT date_trunc('day', CAST(NULL AS Nullable(DateTime)))",
        null(),
    );
    assert_query_error(
        &mut db,
        "SELECT date_trunc('fortnight', to_datetime('2026-04-19 14:35:22'))",
        ErrorCode::InvalidArgument,
    );
}

#[test]
fn date_trunc_tables_and_vectorized_block_path() {
    for_both_engines("date_trunc", |db, _, engine| {
        exec(
            db,
            &format!(
                "CREATE TABLE ts_bulk(
                    id Int64,
                    d Date,
                    d32 Date32,
                    dt DateTime,
                    dt3 DateTime64(3),
                    dt6 DateTime64(6),
                    dt_null Nullable(DateTime)
                 ) {engine}"
            ),
        );
        // 300 rows spaced by 47 seconds -> crosses minutes, hours, and exercises `date_trunc_block`.
        exec(
            db,
            "INSERT INTO ts_bulk \
             SELECT to_int64(number) AS id, \
                    to_date(19723 + to_uint16(number % 20)) AS d, \
                    to_date32(19723 + to_int32(number)) AS d32, \
                    to_datetime(1704067200 + number * 47) AS dt, \
                    to_datetime64(to_float64(1704067200 + number * 47) + 0.345, 3) AS dt3, \
                    to_datetime64(to_float64(1704067200 + number * 47) + 0.345678, 6) AS dt6, \
                    if(number % 50 = 0, NULL, to_datetime(1704067200 + number * 47)) AS dt_null \
             FROM numbers(300)",
        );

        // Verify block path on DateTime and DateTime64(3) & DateTime64(6) for second/minute/hour/day.
        assert_rows(
            db,
            "SELECT id,
                    to_string(date_trunc('second', dt)),
                    to_string(date_trunc('minute', dt)),
                    to_string(date_trunc('hour', dt)),
                    to_string(date_trunc('day', dt)),
                    to_string(date_trunc('minute', dt3)),
                    to_string(date_trunc('hour', dt6)),
                    to_string(date_trunc('week', d)),
                    to_string(date_trunc('month', d32)),
                    to_string(date_trunc('minute', dt_null))
             FROM ts_bulk WHERE id IN (0, 100, 299) ORDER BY id",
            &[
                vec![
                    int(0),
                    text("2024-01-01 00:00:00"),
                    text("2024-01-01 00:00:00"),
                    text("2024-01-01 00:00:00"),
                    text("2024-01-01 00:00:00"),
                    text("2024-01-01 00:00:00.000"),
                    text("2024-01-01 00:00:00.000000"),
                    text("2024-01-01"),
                    text("2024-01-01"),
                    null(),
                ],
                vec![
                    // 100 * 47 = 4700s = 01:18:20
                    int(100),
                    text("2024-01-01 01:18:20"),
                    text("2024-01-01 01:18:00"),
                    text("2024-01-01 01:00:00"),
                    text("2024-01-01 00:00:00"),
                    text("2024-01-01 01:18:00.000"),
                    text("2024-01-01 01:00:00.000000"),
                    text("2024-01-01"),
                    text("2024-04-01"),
                    null(),
                ],
                vec![
                    // 299 * 47 = 14053s = 03:54:13; 2024-01-01 + 19 days = 2024-01-20 (Sat -> Mon 2024-01-15)
                    int(299),
                    text("2024-01-01 03:54:13"),
                    text("2024-01-01 03:54:00"),
                    text("2024-01-01 03:00:00"),
                    text("2024-01-01 00:00:00"),
                    text("2024-01-01 03:54:00.000"),
                    text("2024-01-01 03:00:00.000000"),
                    text("2024-01-15"),
                    text("2024-10-01"),
                    text("2024-01-01 03:54:00"),
                ],
            ],
        );

        // Verify all 300 rows produce valid hourly buckets via GROUP BY.
        assert_rows(
            db,
            "SELECT to_string(date_trunc('hour', dt)) AS hr, count() \
             FROM ts_bulk GROUP BY hr ORDER BY hr",
            &[
                vec![text("2024-01-01 00:00:00"), uint(77)],
                vec![text("2024-01-01 01:00:00"), uint(77)],
                vec![text("2024-01-01 02:00:00"), uint(76)],
                vec![text("2024-01-01 03:00:00"), uint(70)],
            ],
        );
    });
}

// ===========================================================================
// 3. EXTRACT(field FROM dt) & date_part & extract
// ===========================================================================

#[test]
fn extract_and_date_part_all_fields_time_nonreserved_and_views() {
    for_both_engines("extract", |db, _, engine| {
        exec(
            db,
            &format!(
                "CREATE TABLE events(
                    id Int64,
                    d Date,
                    dt DateTime64(6),
                    dt_ny DateTime('America/New_York'),
                    tm Time,
                    tm6 Time64(6)
                 ) {engine}"
            ),
        );
        // 2021-01-01 is Friday (ISO week 53 of ISO year 2020, dow=5, isodow=5, doy=1).
        // 2026-04-19 14:35:22.456789 is Sunday (ISO week 16 of 2026, dow=0, isodow=7, doy=109, Q2).
        // In April (EDT), America/New_York offset is -14400 seconds (-4 hours).
        exec(
            db,
            "INSERT INTO events VALUES
                (1, to_date('2026-04-19'), to_datetime64('2026-04-19 14:35:22.456789', 6),
                 to_datetime('2026-04-19 14:35:22', 'America/New_York'),
                 CAST('14:35:22' AS Time), CAST('14:35:22.456789' AS Time64(6))),
                (2, to_date('2021-01-01'), to_datetime64('2021-01-01 05:06:07.008009', 6),
                 to_datetime('2021-01-01 05:06:07', 'America/New_York'),
                 CAST('05:06:07' AS Time), CAST('05:06:07.008009' AS Time64(6)))",
        );

        // Standard SQL EXTRACT(...) for every calendar and subsecond field.
        assert_rows(
            db,
            "SELECT
                EXTRACT(YEAR FROM dt),
                EXTRACT(MONTH FROM dt),
                EXTRACT(DAY FROM dt),
                EXTRACT(HOUR FROM dt),
                EXTRACT(MINUTE FROM dt),
                EXTRACT(SECOND FROM dt),
                EXTRACT(QUARTER FROM dt),
                EXTRACT(WEEK FROM dt),
                EXTRACT(DOW FROM dt),
                EXTRACT(ISODOW FROM dt),
                EXTRACT(DOY FROM dt),
                EXTRACT(ISOYEAR FROM dt),
                EXTRACT(MILLISECOND FROM dt),
                EXTRACT(MICROSECOND FROM dt),
                EXTRACT(TIMEZONE FROM dt_ny)
             FROM events ORDER BY id",
            &[
                vec![
                    int(2026),
                    int(4),
                    int(19),
                    int(14),
                    int(35),
                    int(22),
                    int(2),
                    int(16),
                    int(0),
                    int(7),
                    int(109),
                    int(2026),
                    int(22_456),
                    int(22_456_789),
                    int(-14_400),
                ],
                vec![
                    int(2021),
                    int(1),
                    int(1),
                    int(5),
                    int(6),
                    int(7),
                    int(1),
                    int(53),
                    int(5),
                    int(5),
                    int(1),
                    int(2020),
                    int(7_008),
                    int(7_008_009),
                    int(-18_000),
                ],
            ],
        );

        // EXTRACT(EPOCH FROM dt) returns Float64 with fractional seconds.
        assert_types(
            db,
            "SELECT EXTRACT(EPOCH FROM dt), EXTRACT(YEAR FROM d) FROM events LIMIT 1",
            &["Float64", "Int64"],
        );
        assert_scalar_approx(
            db,
            "SELECT EXTRACT(EPOCH FROM dt) FROM events WHERE id = 1",
            1_776_609_322.456_789,
            1e-6,
        );

        // date_part(...) with explicit timezone and comma-form extract('field', dt).
        assert_rows(
            db,
            "SELECT date_part('hour', dt, 'America/New_York'),
                    date_part('timezone', dt, 'America/New_York'),
                    extract('year', d),
                    extract('hour', dt, 'UTC')
             FROM events WHERE id = 1",
            &[vec![int(10), int(-14_400), int(2026), int(14)]],
        );

        // Time and Time64 support.
        assert_rows(
            db,
            "SELECT EXTRACT(HOUR FROM tm),
                    EXTRACT(MINUTE FROM tm),
                    EXTRACT(SECOND FROM tm),
                    EXTRACT(MILLISECOND FROM tm6),
                    EXTRACT(MICROSECOND FROM tm6),
                    date_part('epoch', tm)
             FROM events WHERE id = 1",
            &[vec![
                int(14),
                int(35),
                int(22),
                int(22_456),
                int(22_456_789),
                real(14.0 * 3600.0 + 35.0 * 60.0 + 22.0),
            ]],
        );
        // Calendar fields on Time fail with IllegalTypeOfArgument.
        assert_query_error(
            db,
            "SELECT EXTRACT(YEAR FROM tm) FROM events",
            ErrorCode::IllegalTypeOfArgument,
        );
        // Unknown field fails with InvalidArgument.
        assert_query_error(
            db,
            "SELECT date_part('moon_phase', d) FROM events",
            ErrorCode::InvalidArgument,
        );

        // Non-reserved identifier `extract`.
        assert_scalar(db, "SELECT extract FROM (SELECT 42 AS extract)", int(42));

        // CREATE VIEW + SHOW CREATE VIEW round-trip with EXTRACT(...).
        exec(
            db,
            "CREATE VIEW v_extract AS SELECT id, EXTRACT(YEAR FROM d) AS y FROM events",
        );
        assert_rows(
            db,
            "SELECT id, y FROM v_extract ORDER BY id",
            &[vec![int(1), int(2026)], vec![int(2), int(2021)]],
        );
        let ddl = scalar_text(db, "SHOW CREATE VIEW v_extract")
            .expect("SHOW CREATE VIEW should return DDL");
        assert!(
            ddl.contains("v_extract") && ddl.contains("date_part('year', d) AS y"),
            "unexpected SHOW CREATE VIEW output: {ddl}"
        );
        // Re-parsing and re-executing the formatted SELECT query must produce identical rows.
        let (_, select_sql) = ddl
            .split_once("AS SELECT")
            .expect("SHOW CREATE VIEW must contain AS SELECT");
        exec(
            db,
            &format!("CREATE VIEW v_extract_clone AS SELECT{select_sql}"),
        );
        assert_rows(
            db,
            "SELECT id, y FROM v_extract_clone ORDER BY id",
            &[vec![int(1), int(2026)], vec![int(2), int(2021)]],
        );
    });
}

// ===========================================================================
// 4. parse_datetime, strptime, parse_datetime_or_null
// ===========================================================================

#[test]
fn parse_datetime_formats_leap_years_timezones_and_roundtrip() {
    for_both_engines("parse_datetime", |db, _, engine| {
        exec(
            db,
            &format!("CREATE TABLE raw_dates(id Int64, raw Nullable(String), fmt String) {engine}"),
        );
        exec(
            db,
            "INSERT INTO raw_dates VALUES
                (1, '2026-04-19 14:35:22', '%Y-%m-%d %H:%M:%S'),
                (2, '19.04.2026 14:35', '%d.%m.%Y %H:%i'),
                (3, '2026-04-19T14:35:22.123456+02:00', '%Y-%m-%dT%H:%M:%S.%f%z'),
                (4, 'Apr 19, 2026 02:35 PM', '%b %d, %Y %I:%M %p'),
                (5, 'April  9 2026', '%B %e %Y'),
                (6, '2026-04-19 14:35:22', '%F %T'),
                (7, '1704067200', '%s'),
                (8, '2024-02-29', '%Y-%m-%d'),
                (9, NULL, '%Y-%m-%d')",
        );

        assert_rows(
            db,
            "SELECT id, to_string(parse_datetime(raw, fmt)), to_string(strptime(raw, fmt))
             FROM raw_dates ORDER BY id",
            &[
                vec![
                    int(1),
                    text("2026-04-19 14:35:22.000000"),
                    text("2026-04-19 14:35:22.000000"),
                ],
                vec![
                    int(2),
                    text("2026-04-19 14:35:00.000000"),
                    text("2026-04-19 14:35:00.000000"),
                ],
                vec![
                    // 14:35:22+02:00 -> 12:35:22 UTC
                    int(3),
                    text("2026-04-19 12:35:22.123456"),
                    text("2026-04-19 12:35:22.123456"),
                ],
                vec![
                    int(4),
                    text("2026-04-19 14:35:00.000000"),
                    text("2026-04-19 14:35:00.000000"),
                ],
                vec![
                    int(5),
                    text("2026-04-09 00:00:00.000000"),
                    text("2026-04-09 00:00:00.000000"),
                ],
                vec![
                    int(6),
                    text("2026-04-19 14:35:22.000000"),
                    text("2026-04-19 14:35:22.000000"),
                ],
                vec![
                    int(7),
                    text("2024-01-01 00:00:00.000000"),
                    text("2024-01-01 00:00:00.000000"),
                ],
                vec![
                    int(8),
                    text("2024-02-29 00:00:00.000000"),
                    text("2024-02-29 00:00:00.000000"),
                ],
                vec![int(9), null(), null()],
            ],
        );

        // Optional timezone argument: 2026-04-19 10:35:22 in America/New_York (EDT -04:00)
        // is 2026-04-19 14:35:22 UTC.
        assert_types(
            db,
            "SELECT parse_datetime('2026-04-19 10:35:22', '%Y-%m-%d %H:%M:%S', 'America/New_York'),
                    parse_datetime_or_null('bad', '%Y-%m-%d')",
            &[
                "DateTime64(6, 'America/New_York')",
                "Nullable(DateTime64(6))",
            ],
        );
        assert_rows(
            db,
            "SELECT to_string(parse_datetime('2026-04-19 10:35:22', '%Y-%m-%d %H:%M:%S', 'America/New_York')),
                    format_datetime(
                        parse_datetime('2026-04-19 10:35:22', '%Y-%m-%d %H:%M:%S', 'America/New_York'),
                        '%Y-%m-%d %H:%i:%S',
                        'UTC'
                    )",
            &[vec![
                text("2026-04-19 10:35:22.000000"),
                text("2026-04-19 14:35:22"),
            ]],
        );

        // Invalid leap day 2023-02-29 & malformed text: strict errors vs _or_null returns NULL.
        assert_query_error(
            db,
            "SELECT parse_datetime('2023-02-29', '%Y-%m-%d')",
            ErrorCode::CannotParseDatetime,
        );
        assert_query_error(
            db,
            "SELECT strptime('not-a-date', '%Y-%m-%d')",
            ErrorCode::CannotParseDatetime,
        );
        assert_rows(
            db,
            "SELECT parse_datetime_or_null('2023-02-29', '%Y-%m-%d'),
                    parse_datetime_or_null('not-a-date', '%Y-%m-%d'),
                    to_string(parse_datetime_or_null('2024-02-29', '%Y-%m-%d'))",
            &[vec![null(), null(), text("2024-02-29 00:00:00.000000")]],
        );

        // Invalid format specifier fails at bind time even for _or_null.
        assert_query_error(
            db,
            "SELECT parse_datetime_or_null('2026-04-19', '%Q')",
            ErrorCode::InvalidArgument,
        );

        // Round-trip with format_datetime over table rows.
        assert_rows(
            db,
            "SELECT id, format_datetime(parse_datetime(raw, fmt), '%F %T')
             FROM raw_dates WHERE id IN (1, 6, 7, 8) ORDER BY id",
            &[
                vec![int(1), text("2026-04-19 14:35:22")],
                vec![int(6), text("2026-04-19 14:35:22")],
                vec![int(7), text("2024-01-01 00:00:00")],
                vec![int(8), text("2024-02-29 00:00:00")],
            ],
        );
    });
}

// ===========================================================================
// 5. split_part
// ===========================================================================

#[test]
fn split_part_indices_delimiters_utf8_block_path_and_errors() {
    let mut db = mem();

    // Positive indices (1st, middle, last, out-of-range -> '').
    assert_rows(
        &mut db,
        "SELECT split_part('a.b.c', '.', 1),
                split_part('a.b.c', '.', 2),
                split_part('a.b.c', '.', 3),
                split_part('a.b.c', '.', 4)",
        &[vec![text("a"), text("b"), text("c"), text("")]],
    );

    // Negative indices (-1, -2, out-of-range -> '').
    assert_rows(
        &mut db,
        "SELECT split_part('a.b.c', '.', -1),
                split_part('a.b.c', '.', -2),
                split_part('a.b.c', '.', -3),
                split_part('a.b.c', '.', -4)",
        &[vec![text("c"), text("b"), text("a"), text("")]],
    );

    // Multi-char delimiters ('::', ' -> ') including negative index.
    assert_rows(
        &mut db,
        "SELECT split_part('one::two::three', '::', 2),
                split_part('one::two::three', '::', -1),
                split_part('start -> mid -> end', ' -> ', 2),
                split_part('start -> mid -> end', ' -> ', -2),
                split_part('aaa', 'aa', -1),
                split_part('aaa', 'aa', -2)",
        &[vec![
            text("two"),
            text("three"),
            text("mid"),
            text("mid"),
            text("a"),
            text(""),
        ]],
    );

    // Empty delimiter and empty string.
    assert_rows(
        &mut db,
        "SELECT split_part('abc', '', 1),
                split_part('abc', '', -1),
                split_part('abc', '', 2),
                split_part('', ',', 1),
                split_part('', ',', -1),
                split_part('', ',', 2)",
        &[vec![
            text("abc"),
            text("abc"),
            text(""),
            text(""),
            text(""),
            text(""),
        ]],
    );

    // UTF-8 multibyte text and delimiters.
    assert_rows(
        &mut db,
        "SELECT split_part('café::naïve::résumé', '::', 2),
                split_part('α→β→γ', '→', -1),
                split_part('α→β→γ', '→', 1)",
        &[vec![text("naïve"), text("γ"), text("α")]],
    );

    // NULL propagation.
    assert_rows(
        &mut db,
        "SELECT split_part(NULL, '.', 1), split_part('a.b', NULL, 1), split_part('a.b', '.', NULL)",
        &[vec![null(), null(), null()]],
    );

    // Index 0 -> ErrorCode::ArgumentOutOfBound.
    assert_query_error(
        &mut db,
        "SELECT split_part('a.b.c', '.', 0)",
        ErrorCode::ArgumentOutOfBound,
    );

    // Table tests on both MemoryStore and ColumnStore, including >256 rows for `split_part_block`.
    for_both_engines("split_part", |db, _, engine| {
        exec(
            db,
            &format!("CREATE TABLE paths(id Int64, path String, sep String, idx Int32) {engine}"),
        );
        exec(
            db,
            "INSERT INTO paths \
             SELECT to_int64(number) AS id, \
                    concat('org', to_string(number % 5), '/', 'svc', to_string(number), '/v', to_string(number % 3)) AS path, \
                    '/' AS sep, \
                    if(number % 2 = 0, to_int32(2), to_int32(-1)) AS idx \
             FROM numbers(300)",
        );

        // Constant single-byte delimiter + constant positive index exercises `split_part_block`.
        assert_rows(
            db,
            "SELECT id,
                    split_part(path, '/', 1),
                    split_part(path, '/', 2),
                    split_part(path, '/', 3),
                    split_part(path, '/', 4),
                    split_part(path, sep, idx)
             FROM paths WHERE id IN (0, 149, 299) ORDER BY id",
            &[
                vec![
                    int(0),
                    text("org0"),
                    text("svc0"),
                    text("v0"),
                    text(""),
                    text("svc0"),
                ],
                vec![
                    int(149),
                    text("org4"),
                    text("svc149"),
                    text("v2"),
                    text(""),
                    text("v2"),
                ],
                vec![
                    int(299),
                    text("org4"),
                    text("svc299"),
                    text("v2"),
                    text(""),
                    text("v2"),
                ],
            ],
        );
        assert_scalar(
            db,
            "SELECT count() FROM paths WHERE split_part(path, '/', 1) = 'org0'",
            uint(60),
        );
    });
}

// ===========================================================================
// 6. bool_and, every, bool_or
// ===========================================================================

#[test]
fn bool_aggregates_groups_filters_states_parallel_and_windows() {
    for_both_engines("bool_agg", |db, _, engine| {
        exec(
            db,
            &format!(
                "CREATE TABLE flags(
                    id Int64,
                    grp String,
                    b Bool,
                    nb Nullable(Bool),
                    x Int64
                 ) {engine}"
            ),
        );

        // Empty table -> NULL for all three functions.
        assert_nullable_bool(db, "SELECT bool_and(b) FROM flags", None);
        assert_nullable_bool(db, "SELECT every(b) FROM flags", None);
        assert_nullable_bool(db, "SELECT bool_or(b) FROM flags", None);

        exec(
            db,
            "INSERT INTO flags VALUES
                (1, 'all_true',  true,  true,  5),
                (2, 'all_true',  true,  NULL,  8),
                (3, 'mixed',     true,  true,  12),
                (4, 'mixed',     false, false, -1),
                (5, 'mixed',     true,  NULL,  3),
                (6, 'all_false', false, false, 0),
                (7, 'all_false', false, NULL,  -5),
                (8, 'all_null',  true,  NULL,  1),
                (9, 'all_null',  false, NULL,  2)",
        );

        // Bool column, Nullable(Bool), and UInt8 comparison expressions (x > 0, x > 10).
        let qr = query(
            db,
            "SELECT grp,
                    bool_and(b),
                    every(b),
                    bool_or(b),
                    bool_and(nb),
                    bool_or(nb),
                    bool_and(x > 0),
                    bool_or(x > 10)
             FROM flags GROUP BY grp ORDER BY grp",
        );
        assert_eq!(qr.rows.len(), 4);
        assert_eq!(
            qr.rows,
            vec![
                vec![
                    text("all_false"),
                    Value::UInt64(0),
                    Value::UInt64(0),
                    Value::UInt64(0),
                    Value::UInt64(0),
                    Value::UInt64(0),
                    Value::UInt64(0),
                    Value::UInt64(0),
                ],
                vec![
                    text("all_null"),
                    Value::UInt64(0),
                    Value::UInt64(0),
                    Value::UInt64(1),
                    Value::Null,
                    Value::Null,
                    Value::UInt64(1),
                    Value::UInt64(0),
                ],
                vec![
                    text("all_true"),
                    Value::UInt64(1),
                    Value::UInt64(1),
                    Value::UInt64(1),
                    Value::UInt64(1),
                    Value::UInt64(1),
                    Value::UInt64(1),
                    Value::UInt64(0),
                ],
                vec![
                    text("mixed"),
                    Value::UInt64(0),
                    Value::UInt64(0),
                    Value::UInt64(1),
                    Value::UInt64(0),
                    Value::UInt64(1),
                    Value::UInt64(0),
                    Value::UInt64(1),
                ],
            ]
        );

        // HAVING, FILTER (WHERE ...), and DISTINCT.
        assert_rows(
            db,
            "SELECT grp FROM flags GROUP BY grp HAVING bool_and(x > 0) = true ORDER BY grp",
            &[vec![text("all_null")], vec![text("all_true")]],
        );
        assert_nullable_bool(
            db,
            "SELECT bool_and(b) FILTER (WHERE id IN (1, 2, 3, 5)) FROM flags",
            Some(true),
        );
        assert_nullable_bool(
            db,
            "SELECT bool_or(b) FILTER (WHERE id > 100) FROM flags",
            None,
        );
        assert_nullable_bool(
            db,
            "SELECT bool_and(DISTINCT b) FROM flags WHERE grp = 'all_true'",
            Some(true),
        );
        assert_nullable_bool(
            db,
            "SELECT bool_or(DISTINCT nb) FROM flags WHERE grp = 'mixed'",
            Some(true),
        );

        // -State / -Merge round-trip stored in a table with AggregateFunction columns.
        exec(
            db,
            &format!(
                "CREATE TABLE flag_states(
                    id Int64,
                    grp String,
                    s_and AggregateFunction(bool_and, Nullable(Bool)),
                    s_or AggregateFunction(bool_or, Nullable(Bool))
                 ) {engine}"
            ),
        );
        exec(
            db,
            "INSERT INTO flag_states \
             SELECT 1, grp, bool_andState(nb), bool_orState(nb) FROM flags WHERE id <= 4 GROUP BY grp",
        );
        exec(
            db,
            "INSERT INTO flag_states \
             SELECT 2, grp, bool_andState(nb), bool_orState(nb) FROM flags WHERE id > 4 GROUP BY grp",
        );
        let merged = query(
            db,
            "SELECT grp, bool_andMerge(s_and), bool_orMerge(s_or) \
             FROM flag_states GROUP BY grp ORDER BY grp",
        );
        assert_eq!(
            merged.rows,
            vec![
                vec![text("all_false"), Value::UInt64(0), Value::UInt64(0)],
                vec![text("all_null"), Value::Null, Value::Null],
                vec![text("all_true"), Value::UInt64(1), Value::UInt64(1)],
                vec![text("mixed"), Value::UInt64(0), Value::UInt64(1)],
            ]
        );

        // Window functions: bool_and / bool_or OVER (...).
        let win = query(
            db,
            "SELECT id,
                    bool_and(b) OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
                    bool_or(b) OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
             FROM flags WHERE grp = 'mixed' ORDER BY id",
        );
        assert_eq!(
            win.rows,
            vec![
                vec![int(3), Value::UInt64(1), Value::UInt64(1)],
                vec![int(4), Value::UInt64(0), Value::UInt64(1)],
                vec![int(5), Value::UInt64(0), Value::UInt64(1)],
            ]
        );

        // Parallel execution over >5000 rows.
        exec(
            db,
            &format!("CREATE TABLE big_flags(id Int64, g UInt8, v Bool) {engine}"),
        );
        exec(
            db,
            "INSERT INTO big_flags \
             SELECT to_int64(number), \
                    to_uint8(number % 4), \
                    CASE number % 4 \
                        WHEN 0 THEN true \
                        WHEN 1 THEN false \
                        WHEN 2 THEN (number != 5554) \
                        ELSE (number = 5555) \
                    END \
             FROM numbers(6000)",
        );
        exec(db, "SET max_workers = 4, merge_min_rows_per_task = 512");
        let par = query(
            db,
            "SELECT g, bool_and(v), every(v), bool_or(v) FROM big_flags GROUP BY g ORDER BY g",
        );
        assert_eq!(
            par.rows,
            vec![
                vec![
                    uint(0),
                    Value::UInt64(1),
                    Value::UInt64(1),
                    Value::UInt64(1)
                ],
                vec![
                    uint(1),
                    Value::UInt64(0),
                    Value::UInt64(0),
                    Value::UInt64(0)
                ],
                vec![
                    uint(2),
                    Value::UInt64(0),
                    Value::UInt64(0),
                    Value::UInt64(1)
                ],
                vec![
                    uint(3),
                    Value::UInt64(0),
                    Value::UInt64(0),
                    Value::UInt64(1)
                ],
            ]
        );
    });
}

// ===========================================================================
// 7. json_agg & json_object_agg
// ===========================================================================

#[test]
fn json_agg_and_json_object_agg_types_ordering_states_and_windows() {
    for_both_engines("json_agg", |db, _, engine| {
        exec(
            db,
            &format!(
                "CREATE TABLE items(
                    id Int64,
                    grp String,
                    k Nullable(String),
                    i Nullable(Int64),
                    f Float64,
                    b Bool,
                    s Nullable(String),
                    arr Array(Int64),
                    mp Map(String, Int64),
                    js JSON
                 ) {engine}"
            ),
        );

        // Empty table -> NULL.
        assert_scalar(&mut *db, "SELECT json_agg(i) FROM items", null());
        assert_scalar(&mut *db, "SELECT json_object_agg(k, i) FROM items", null());

        exec(
            db,
            r#"INSERT INTO items VALUES
                (1, 'g1', 'a', 10, 1.5, true,  'hi "there"', [1, 2], map('x', 1), '{"p":1}'),
                (2, 'g1', 'b', NULL, 2.5, false, NULL,       [3],    map('y', 2), '{"p":2}'),
                (3, 'g1', 'a', 30, 3.5, true,  'line\nbreak', [],    map(),       '{"p":3}'),
                (4, 'g2', 'k1', 10, 0.5, false, 'ok',        [9],    map('z', 9), '{"p":9}')"#,
        );

        // Mixed SQL types + NULL preserved as JSON `null`.
        assert_rows(
            db,
            "SELECT json_agg(i ORDER BY id),
                    json_agg(f ORDER BY id),
                    json_agg(b ORDER BY id),
                    json_agg(s ORDER BY id),
                    json_agg(arr ORDER BY id),
                    json_agg(mp ORDER BY id),
                    json_agg(js ORDER BY id)
             FROM items WHERE grp = 'g1'",
            &[vec![
                text("[10,null,30]"),
                text("[1.5,2.5,3.5]"),
                text("[true,false,true]"),
                text(r#"["hi \"there\"",null,"line\nbreak"]"#),
                text("[[1,2],[3],[]]"),
                text(r#"[{"x":1},{"y":2},{}]"#),
                text(r#"[{"p":1},{"p":2},{"p":3}]"#),
            ]],
        );

        // GROUP BY, ORDER BY DESC inside json_agg, DISTINCT, FILTER (WHERE ...).
        assert_rows(
            db,
            "SELECT grp, json_agg(i ORDER BY id DESC) FROM items GROUP BY grp ORDER BY grp",
            &[
                vec![text("g1"), text("[30,null,10]")],
                vec![text("g2"), text("[10]")],
            ],
        );
        assert_scalar(
            db,
            "SELECT json_agg(DISTINCT i ORDER BY i ASC NULLS LAST) FROM items",
            text("[10,30,null]"),
        );
        assert_rows(
            db,
            "SELECT json_agg(i ORDER BY id) FILTER (WHERE i IS NOT NULL),
                    json_agg(i) FILTER (WHERE id > 999)
             FROM items",
            &[vec![text("[10,30,10]"), null()]],
        );

        // json_object_agg: duplicate key 'a' -> last value wins (30), NULL value -> JSON null.
        assert_rows(
            db,
            "SELECT grp, json_object_agg(k, i ORDER BY id ASC) \
             FROM items GROUP BY grp ORDER BY grp",
            &[
                vec![text("g1"), text(r#"{"a":30,"b":null}"#)],
                vec![text("g2"), text(r#"{"k1":10}"#)],
            ],
        );

        // NULL key in json_object_agg -> ErrorCode::InvalidArgument.
        exec(
            db,
            &format!("CREATE TABLE null_keys(id Int64, k Nullable(String), v Int64) {engine}"),
        );
        exec(db, "INSERT INTO null_keys VALUES (1, NULL, 10)");
        assert_query_error(
            db,
            "SELECT json_object_agg(k, v) FROM null_keys",
            ErrorCode::InvalidArgument,
        );

        // -State / -Merge round-trip stored in AggregateFunction columns.
        exec(
            db,
            &format!(
                "CREATE TABLE json_states(
                    id Int64,
                    grp String,
                    st_arr AggregateFunction(json_agg, Nullable(Int64)),
                    st_obj AggregateFunction(json_object_agg, Nullable(String), Nullable(Int64))
                 ) {engine}"
            ),
        );
        exec(
            db,
            "INSERT INTO json_states \
             SELECT 1, grp, json_aggState(i), json_object_aggState(k, i) \
             FROM items WHERE id <= 2 GROUP BY grp",
        );
        exec(
            db,
            "INSERT INTO json_states \
             SELECT 2, grp, json_aggState(i), json_object_aggState(k, i) \
             FROM items WHERE id > 2 GROUP BY grp",
        );
        assert_rows(
            db,
            "SELECT grp, json_aggMerge(st_arr), json_object_aggMerge(st_obj) \
             FROM json_states GROUP BY grp ORDER BY grp",
            &[
                vec![
                    text("g1"),
                    text("[10,null,30]"),
                    text(r#"{"a":30,"b":null}"#),
                ],
                vec![text("g2"), text("[10]"), text(r#"{"k1":10}"#)],
            ],
        );

        // Window frame repeated finalize.
        assert_rows(
            db,
            "SELECT id,
                    json_agg(i) OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
                    json_object_agg(k, i) OVER (PARTITION BY grp ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
             FROM items WHERE grp = 'g1' ORDER BY id",
            &[
                vec![int(1), text("[10]"), text(r#"{"a":10}"#)],
                vec![int(2), text("[10,null]"), text(r#"{"a":10,"b":null}"#)],
                vec![
                    int(3),
                    text("[10,null,30]"),
                    text(r#"{"a":30,"b":null}"#),
                ],
            ],
        );
    });
}

// ===========================================================================
// 8. json_build_object (json_object) & json_build_array (json_array)
// ===========================================================================

#[test]
fn json_build_object_and_array_scalars_tables_and_errors() {
    let mut db = mem();

    // Empty calls -> '{}' and '[]' for both canonical names and aliases.
    assert_rows(
        &mut db,
        "SELECT json_build_object(), json_object(), json_build_array(), json_array()",
        &[vec![text("{}"), text("{}"), text("[]"), text("[]")]],
    );

    // NULL values become JSON `null` (never SQL NULL), non-string scalar keys formatted as strings.
    assert_rows(
        &mut db,
        r#"SELECT json_build_array(1, NULL, 'a"b', true, 2.5),
                  json_array(NULL, NULL),
                  json_build_object('x', NULL, 42, 'num_key', true, 1),
                  json_object('flag', false, 'empty', NULL)"#,
        &[vec![
            text(r#"[1,null,"a\"b",true,2.5]"#),
            text("[null,null]"),
            text(r#"{"x":null,"42":"num_key","true":1}"#),
            text(r#"{"flag":false,"empty":null}"#),
        ]],
    );

    // Nested calls: json_build_array inside json_build_object, plus JSON-typed nested object.
    assert_rows(
        &mut db,
        r#"SELECT json_build_object('items', json_build_array(1, NULL, 'a"b')),
                  json_build_object('nested', CAST(json_build_object('k', 7) AS JSON), 'arr', [1, 2])"#,
        &[vec![
            text(r#"{"items":"[1,null,\"a\\\"b\"]"}"#),
            text(r#"{"nested":{"k":7},"arr":[1,2]}"#),
        ]],
    );

    // Odd argument count -> ErrorCode::WrongArgumentCount.
    assert_query_error(
        &mut db,
        "SELECT json_build_object('only_key')",
        ErrorCode::WrongArgumentCount,
    );
    assert_query_error(
        &mut db,
        "SELECT json_object('a', 1, 'dangling')",
        ErrorCode::WrongArgumentCount,
    );

    // NULL key -> ErrorCode::InvalidArgument.
    assert_query_error(
        &mut db,
        "SELECT json_build_object(NULL, 1)",
        ErrorCode::InvalidArgument,
    );

    // Table evaluation on both MemoryStore and ColumnStore.
    for_both_engines("json_build", |db, _, engine| {
        exec(
            db,
            &format!(
                "CREATE TABLE kv(id Int64, k Nullable(String), v Nullable(Int64), tag String) {engine}"
            ),
        );
        exec(
            db,
            "INSERT INTO kv VALUES (1, 'alpha', 10, 't1'), (2, 'beta', NULL, 't2')",
        );
        assert_rows(
            db,
            "SELECT id, json_build_object(k, v, id, tag), json_build_array(k, v, tag) \
             FROM kv ORDER BY id",
            &[
                vec![
                    int(1),
                    text(r#"{"alpha":10,"1":"t1"}"#),
                    text(r#"["alpha",10,"t1"]"#),
                ],
                vec![
                    int(2),
                    text(r#"{"beta":null,"2":"t2"}"#),
                    text(r#"["beta",null,"t2"]"#),
                ],
            ],
        );

        // Runtime NULL key in a table column fails with InvalidArgument.
        exec(db, "INSERT INTO kv VALUES (3, NULL, 5, 't3')");
        assert_query_error(
            db,
            "SELECT json_build_object(k, v) FROM kv",
            ErrorCode::InvalidArgument,
        );
    });
}

// ===========================================================================
// 9. json_set & json_remove
// ===========================================================================

#[test]
fn json_set_and_json_remove_paths_types_tables_and_errors() {
    let mut db = mem();

    // JSONPath strings: $.a, $.a.b (auto-creates intermediate object), $.arr[0], $.arr[3] append,
    // $.a."dot.key", and $ root replace.
    assert_rows(
        &mut db,
        r#"SELECT json_set('{"a":1}', '$.a', 2),
                  json_set('{}', '$.a.b', 42),
                  json_set('{"arr":[10,20,30]}', '$.arr[0]', 99),
                  json_set('{"arr":[10,20,30]}', '$.arr[3]', 40),
                  json_set('{"a":{}}', '$.a."dot.key"', 'val'),
                  json_set('{"a":1}', '$', 123)"#,
        &[vec![
            text(r#"{"a":2}"#),
            text(r#"{"a":{"b":42}}"#),
            text(r#"{"arr":[99,20,30]}"#),
            text(r#"{"arr":[10,20,30,40]}"#),
            text(r#"{"a":{"dot.key":"val"}}"#),
            text("123"),
        ]],
    );

    // Array(String) paths and multiple path/value pairs in one call.
    assert_rows(
        &mut db,
        r#"SELECT json_set('{"a":{"b":1}}', ['a', 'b'], 9),
                  json_set('{"x":1}', '$.x', 2, '$.y', 'two', '$.z', NULL)"#,
        &[vec![
            text(r#"{"a":{"b":9}}"#),
            text(r#"{"x":2,"y":"two","z":null}"#),
        ]],
    );

    // JSON-typed value embeds object vs String value embeds escaped string.
    assert_rows(
        &mut db,
        r#"SELECT json_set('{}', '$.obj', CAST('{"nested":1}' AS JSON)),
                  json_set('{}', '$.str', '{"nested":1}')"#,
        &[vec![
            text(r#"{"obj":{"nested":1}}"#),
            text(r#"{"str":"{\"nested\":1}"}"#),
        ]],
    );

    // Unreachable array-index path must remain a strict no-op (no orphan empty objects),
    // and updating a duplicated object key collapses stale duplicates.
    assert_rows(
        &mut db,
        r#"SELECT json_set('{}', '$.a.b[0]', 42),
                  json_set('{}', '$.a.b.c[0].d', 42),
                  json_set('{"a":{"b":1}}', '$.a.c.d[0]', 42),
                  json_set('{"a":1,"b":2,"a":3}', '$.a', 99)"#,
        &[vec![
            text(r#"{}"#),
            text(r#"{}"#),
            text(r#"{"a":{"b":1}}"#),
            text(r#"{"a":99,"b":2}"#),
        ]],
    );

    // json_remove: missing path no-op, multiple keys and array indices (sequential shift).
    assert_rows(
        &mut db,
        r#"SELECT json_remove('{"a":1,"b":2}', '$.missing'),
                  json_remove('{"a":1,"b":2,"c":3}', '$.a', '$.c'),
                  json_remove('{"arr":[10,20,30,40]}', '$.arr[1]', '$.arr[1]'),
                  json_remove('{"a":{"b":1,"c":2}}', ['a', 'b'])"#,
        &[vec![
            text(r#"{"a":1,"b":2}"#),
            text(r#"{"b":2}"#),
            text(r#"{"arr":[10,40]}"#),
            text(r#"{"a":{"c":2}}"#),
        ]],
    );

    // NULL doc -> NULL (and NULL path -> NULL).
    assert_rows(
        &mut db,
        "SELECT json_set(NULL, '$.a', 1),
                json_set('{}', NULL, 1),
                json_remove(NULL, '$.a'),
                json_remove('{}', NULL)",
        &[vec![null(), null(), null(), null()]],
    );

    // Errors: malformed JSON -> IncorrectData; removing root '$' -> InvalidArgument;
    // malformed JSONPath -> InvalidArgument; odd trailing arg -> WrongArgumentCount.
    assert_query_error(
        &mut db,
        "SELECT json_set('{not json', '$.a', 1)",
        ErrorCode::IncorrectData,
    );
    assert_query_error(
        &mut db,
        "SELECT json_remove('{not json', '$.a')",
        ErrorCode::IncorrectData,
    );
    assert_query_error(
        &mut db,
        r#"SELECT json_remove('{"a":1}', '$')"#,
        ErrorCode::InvalidArgument,
    );
    assert_query_error(
        &mut db,
        r#"SELECT json_remove('{"a":1}', CAST([] AS Array(String)))"#,
        ErrorCode::InvalidArgument,
    );
    assert_query_error(
        &mut db,
        r#"SELECT json_set('{"a":1}', 'bad.path', 2)"#,
        ErrorCode::InvalidArgument,
    );
    assert_query_error(
        &mut db,
        r#"SELECT json_set('{"a":1}', '$.a', 2, '$.b')"#,
        ErrorCode::WrongArgumentCount,
    );

    // Dynamic path/doc evaluation on both MemoryStore and ColumnStore tables.
    for_both_engines("json_mutate", |db, _, engine| {
        exec(
            db,
            &format!(
                "CREATE TABLE docs(
                    id Int64,
                    doc Nullable(String),
                    p String,
                    arr_p Array(String),
                    val Nullable(Int64)
                 ) {engine}"
            ),
        );
        exec(
            db,
            r#"INSERT INTO docs VALUES
                (1, '{"a":1,"b":2}', '$.a', ['b'], 10),
                (2, '{"a":{"k":1},"arr":[1,2]}', '$.arr[2]', ['a', 'k'], NULL),
                (3, NULL, '$.a', ['a'], 5)"#,
        );
        assert_rows(
            db,
            "SELECT id, json_set(doc, p, val), json_remove(doc, arr_p) FROM docs ORDER BY id",
            &[
                vec![int(1), text(r#"{"a":10,"b":2}"#), text(r#"{"a":1}"#)],
                vec![
                    int(2),
                    text(r#"{"a":{"k":1},"arr":[1,2,null]}"#),
                    text(r#"{"a":{},"arr":[1,2]}"#),
                ],
                vec![int(3), null(), null()],
            ],
        );
    });
}

// ===========================================================================
// 10. unnest, json_each, json_array_elements
// ===========================================================================

#[test]
fn table_expansion_standalone_lateral_views_and_errors() {
    let mut db = mem();

    // Standalone unnest (single array & multi-array NULL-padded).
    assert_rows(
        &mut db,
        "SELECT unnest FROM unnest([10, 20, 30])",
        &[vec![uint(10)], vec![uint(20)], vec![uint(30)]],
    );
    assert_rows(
        &mut db,
        "SELECT num, label FROM unnest([1, 2], ['a', 'b', 'c']) AS u(num, label)",
        &[
            vec![uint(1), text("a")],
            vec![uint(2), text("b")],
            vec![null(), text("c")],
        ],
    );

    // Standalone json_each & json_array_elements.
    assert_rows(
        &mut db,
        r#"SELECT k, v FROM json_each('{"a":1,"b":"hi"}') AS e(k, v)"#,
        &[vec![text("a"), text("1")], vec![text("b"), text(r#""hi""#)]],
    );
    assert_rows(
        &mut db,
        r#"SELECT v FROM json_array_elements('[1, "x", {"k":2}]') AS el(v)"#,
        &[
            vec![text("1")],
            vec![text(r#""x""#)],
            vec![text(r#"{"k":2}"#)],
        ],
    );

    // Column alias count mismatch -> ErrorCode::ColumnCountMismatch.
    assert_query_error(
        &mut db,
        "SELECT * FROM unnest([1, 2]) AS u(a, b)",
        ErrorCode::ColumnCountMismatch,
    );
    assert_query_error(
        &mut db,
        r#"SELECT * FROM json_each('{"a":1}') AS e(only_one)"#,
        ErrorCode::ColumnCountMismatch,
    );

    // Invalid JSON and wrong container shape -> ErrorCode::IncorrectData.
    assert_query_error(
        &mut db,
        "SELECT * FROM json_each('{broken')",
        ErrorCode::IncorrectData,
    );
    assert_query_error(
        &mut db,
        "SELECT * FROM json_each('[1, 2]')",
        ErrorCode::IncorrectData,
    );
    assert_query_error(
        &mut db,
        "SELECT * FROM json_array_elements('{broken')",
        ErrorCode::IncorrectData,
    );
    assert_query_error(
        &mut db,
        r#"SELECT * FROM json_array_elements('{"a":1}')"#,
        ErrorCode::IncorrectData,
    );

    // Correlated LATERAL on both MemoryStore and ColumnStore tables, plus CREATE VIEW round-trip.
    for_both_engines("expand_lateral", |db, _, engine| {
        exec(
            db,
            &format!("CREATE TABLE t_arr(id Int64, arr Array(Int64)) {engine}"),
        );
        exec(
            db,
            "INSERT INTO t_arr VALUES (1, [10, 20]), (2, []), (3, [30])",
        );

        // Comma LATERAL drops rows with empty array; LEFT JOIN LATERAL ... ON true preserves them.
        assert_rows(
            db,
            "SELECT t_arr.id, u.val \
             FROM t_arr, LATERAL unnest(t_arr.arr) AS u(val) \
             ORDER BY t_arr.id, u.val",
            &[
                vec![int(1), int(10)],
                vec![int(1), int(20)],
                vec![int(3), int(30)],
            ],
        );
        assert_rows(
            db,
            "SELECT t_arr.id, u.val \
             FROM t_arr LEFT JOIN LATERAL unnest(t_arr.arr) AS u(val) ON true \
             ORDER BY t_arr.id, u.val NULLS FIRST",
            &[
                vec![int(1), int(10)],
                vec![int(1), int(20)],
                vec![int(2), null()],
                vec![int(3), int(30)],
            ],
        );

        exec(
            db,
            &format!(
                "CREATE TABLE t_json(id Int64, obj_doc Nullable(String), arr_doc Nullable(String)) {engine}"
            ),
        );
        exec(
            db,
            r#"INSERT INTO t_json VALUES
                (1, '{"x":1,"y":"hi"}', '[10, "a"]'),
                (2, '{}',               '[]'),
                (3, NULL,               NULL)"#,
        );

        assert_rows(
            db,
            "SELECT t_json.id, e.k, e.v \
             FROM t_json, LATERAL json_each(t_json.obj_doc) AS e(k, v) \
             ORDER BY t_json.id, e.k",
            &[
                vec![int(1), text("x"), text("1")],
                vec![int(1), text("y"), text(r#""hi""#)],
            ],
        );
        assert_rows(
            db,
            "SELECT t_json.id, el.v \
             FROM t_json LEFT JOIN LATERAL json_array_elements(t_json.arr_doc) AS el(v) ON true \
             ORDER BY t_json.id, el.v NULLS FIRST",
            &[
                vec![int(1), text(r#""a""#)],
                vec![int(1), text("10")],
                vec![int(2), null()],
                vec![int(3), null()],
            ],
        );

        // Invalid JSON in a LATERAL column fails with ErrorCode::IncorrectData.
        exec(
            db,
            &format!("CREATE TABLE t_bad_json(id Int64, doc String) {engine}"),
        );
        exec(db, "INSERT INTO t_bad_json VALUES (1, 'not-json')");
        assert_query_error(
            db,
            "SELECT e.k, e.v FROM t_bad_json, LATERAL json_each(t_bad_json.doc) AS e(k, v)",
            ErrorCode::IncorrectData,
        );

        // CREATE VIEW + SHOW CREATE VIEW round-trip preserving `AS u(val)`.
        exec(
            db,
            "CREATE VIEW v_unnest AS \
             SELECT t_arr.id, u.val FROM t_arr, LATERAL unnest(t_arr.arr) AS u(val)",
        );
        assert_rows(
            db,
            "SELECT id, val FROM v_unnest ORDER BY id, val",
            &[
                vec![int(1), int(10)],
                vec![int(1), int(20)],
                vec![int(3), int(30)],
            ],
        );
        let ddl = scalar_text(db, "SHOW CREATE VIEW v_unnest")
            .expect("SHOW CREATE VIEW should return DDL");
        assert!(
            ddl.contains("AS u(val)"),
            "expected column alias list in SHOW CREATE VIEW output, got: {ddl}"
        );
        let (_, select_sql) = ddl
            .split_once("AS SELECT")
            .expect("SHOW CREATE VIEW must contain AS SELECT");
        exec(
            db,
            &format!("CREATE VIEW v_unnest_clone AS SELECT{select_sql}"),
        );
        assert_rows(
            db,
            "SELECT id, val FROM v_unnest_clone ORDER BY id, val",
            &[
                vec![int(1), int(10)],
                vec![int(1), int(20)],
                vec![int(3), int(30)],
            ],
        );
    });
}

// ===========================================================================
// 11. Introspection (system.sql_functions & system.source_functions)
// ===========================================================================

#[test]
fn catalog_introspection_lists_all_top10_functions_with_descriptions() {
    let mut db = mem();

    let expected_sql_functions = [
        "bool_and",
        "bool_or",
        "date_part",
        "date_trunc",
        "every",
        "extract",
        "json_agg",
        "json_array",
        "json_build_array",
        "json_build_object",
        "json_object",
        "json_object_agg",
        "json_remove",
        "json_set",
        "parse_datetime",
        "parse_datetime_or_null",
        "regex_replace",
        "regexp_replace",
        "split_part",
        "strptime",
    ];
    let in_list = expected_sql_functions
        .iter()
        .map(|n| format!("'{n}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let qr = query(
        &mut db,
        &format!(
            "SELECT function_name, summary FROM system.sql_functions \
             WHERE function_name IN ({in_list}) ORDER BY function_name"
        ),
    );
    let found: Vec<&str> = qr
        .rows
        .iter()
        .map(|row| std::str::from_utf8(row[0].as_bytes().unwrap()).unwrap())
        .collect();
    assert_eq!(found, expected_sql_functions);
    for row in &qr.rows {
        let name = std::str::from_utf8(row[0].as_bytes().unwrap()).unwrap();
        let summary = std::str::from_utf8(row[1].as_bytes().unwrap()).unwrap();
        assert!(
            !summary.trim().is_empty(),
            "system.sql_functions summary for '{name}' must not be empty"
        );
    }

    let expected_source_functions = ["json_array_elements", "json_each", "unnest"];
    let src_qr = query(
        &mut db,
        "SELECT function_name, summary, allowed_in_read_only_mode \
         FROM system.source_functions \
         WHERE function_name IN ('unnest', 'json_each', 'json_array_elements') \
         ORDER BY function_name",
    );
    let found_src: Vec<&str> = src_qr
        .rows
        .iter()
        .map(|row| std::str::from_utf8(row[0].as_bytes().unwrap()).unwrap())
        .collect();
    assert_eq!(found_src, expected_source_functions);
    for row in &src_qr.rows {
        let name = std::str::from_utf8(row[0].as_bytes().unwrap()).unwrap();
        let summary = std::str::from_utf8(row[1].as_bytes().unwrap()).unwrap();
        assert!(
            !summary.trim().is_empty(),
            "system.source_functions summary for '{name}' must not be empty"
        );
        assert_eq!(
            row[2],
            Value::UInt64(1),
            "source function '{name}' should be allowed in read-only mode"
        );
    }
}

#[test]
fn parallel_distinct_aggregates_preserve_collated_values_and_scan_order() {
    let dir = TempDb::new("parallel_distinct_order");
    let mut db = dir.open();
    exec(
        &mut db,
        "CREATE TABLE items (
            g UInt32,
            id UInt64,
            w String COLLATE 'en-u-ks-level1',
            fs FixedString(8),
            k String,
            v UInt64
         ) ENGINE = ColumnStore ORDER BY (g, id)",
    );

    // Insert 4 separate parts so parallel morsels split across multiple workers.
    exec(
        &mut db,
        "INSERT INTO items VALUES
            (1, 10, 'Beta',  'Beta',  'k1', 100),
            (1, 20, 'beta',  'beta',  'k1', 100),
            (1, 30, 'Delta', 'Delta', 'k2', 200),
            (2, 11, 'Zeta',  'Zeta',  'k1', 10)",
    );
    exec(
        &mut db,
        "INSERT INTO items VALUES
            (1, 40, 'Alpha', 'Alpha', 'k1', 101),
            (1, 50, 'Gamma', 'Gamma', 'k2', 201),
            (1, 60, 'DELTA', 'DELTA', 'k3', 300),
            (2, 22, 'Eta',   'Eta',   'k2', 20)",
    );
    exec(
        &mut db,
        "INSERT INTO items VALUES
            (1, 70, 'Epsilon', 'Epsilon', 'k1', 102),
            (1, 80, 'alpha',   'alpha',   'k3', 301),
            (2, 33, 'zeta',    'zeta',    'k1', 30),
            (2, 44, 'Theta',   'Theta',   'k3', 40)",
    );
    exec(
        &mut db,
        "INSERT INTO items VALUES
            (1, 90,  'Omega', 'Omega', 'k4', 400),
            (1, 100, 'gamma', 'gamma', 'k2', 202),
            (2, 55,  'Iota',  'Iota',  'k2', 50),
            (2, 66,  'ETA',   'ETA',   'k4', 60)",
    );

    let queries = [
        "SELECT count(DISTINCT w), min(DISTINCT w), max(DISTINCT w), \
                count(DISTINCT fs), min(DISTINCT fs), max(DISTINCT fs) \
         FROM items",
        "SELECT g, count(DISTINCT w), min(DISTINCT w), max(DISTINCT w), \
                count(DISTINCT fs), min(DISTINCT fs) \
         FROM items GROUP BY g ORDER BY g",
        "SELECT json_agg(DISTINCT id), json_agg(DISTINCT w), \
                json_object_agg(DISTINCT k, v), argMin(DISTINCT id, k) \
         FROM items",
        "SELECT g, json_agg(DISTINCT id), json_agg(DISTINCT w), \
                json_object_agg(DISTINCT k, v), argMin(DISTINCT id, k) \
         FROM items GROUP BY g ORDER BY g",
    ];

    for sql in queries {
        exec(&mut db, "SET max_workers = 1");
        let sequential = query(&mut db, sql).rows;
        exec(&mut db, "SET max_workers = 4");
        let parallel = query(&mut db, sql).rows;
        assert_eq!(parallel, sequential, "mismatch for query: {sql}");
    }
}
