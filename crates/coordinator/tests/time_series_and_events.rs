/*!
 * End-to-end SQL integration tests for Phase 4B (Time-Series and Event Analytics):
 * - Time-window scalars: `time_bucket`, `tumble_start`, `tumble_end`, `hop_start`, `hop_end`
 * - Event-analysis aggregates: `retention`, `window_funnel`, `sequence_match`,
 *   `sequence_count`, `sequence_next_node` (plus `-State`/`-Merge`/`-If` combinators)
 * - Gap filling & interpolation: `ORDER BY ... WITH FILL [FROM ...] [TO ...] [STEP ...]
 *   [STALENESS ...] [INTERPOLATE (...)]` including `LOCF`, partitioned prefixes, nested
 *   multi-column fill, streaming `LIMIT`, prepared bind parameters, `EXPLAIN`, transactions,
 *   `MemoryStore` & `ColumnStore` engines, `system.sql_functions` metadata, and error codes.
 */

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use coordinator::{Connection, ErrorCode, Value};

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "coordinator_4b_{label}_{}_{n}_{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }

    fn open(&self) -> Connection {
        Connection::open(&self.0).expect("open db")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn query_rows(db: &mut Connection, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql)
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"))
        .rows
}

fn scalar(db: &mut Connection, sql: &str) -> Value {
    let rows = query_rows(db, sql);
    assert_eq!(rows.len(), 1, "expected 1 row for `{sql}`");
    assert_eq!(rows[0].len(), 1, "expected 1 column for `{sql}`");
    rows[0][0].clone()
}

fn expect_err(db: &mut Connection, sql: &str, expected: ErrorCode) {
    let err = db
        .query(sql)
        .expect_err(&format!("expected {expected:?} for `{sql}`"));
    assert_eq!(
        err.error_code(),
        expected,
        "wrong error code for `{sql}`: {err}"
    );
}

// ============================================================================
// 1. Time-window scalar functions: time_bucket, tumble_*, hop_*
// ============================================================================

#[test]
fn time_bucket_intervals_origins_timezones_and_integers() {
    let dir = TempDir::new("time_bucket");
    let mut db = dir.open();

    // Standard INTERVAL and string interval forms on DateTime.
    assert_eq!(
        scalar(
            &mut db,
            "SELECT to_string(time_bucket(INTERVAL 15 MINUTE, to_datetime('2024-06-01 10:22:45')))"
        ),
        Value::string("2024-06-01 10:15:00")
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT to_string(TIME_BUCKET('15 minutes', to_datetime('2024-06-01 10:22:45')))"
        ),
        Value::string("2024-06-01 10:15:00")
    );

    // Origin BEFORE ts and origin AFTER ts (TimescaleDB/date_bin Euclidean alignment).
    assert_eq!(
        scalar(
            &mut db,
            "SELECT to_string(time_bucket(INTERVAL 10 MINUTE, to_datetime('2024-06-01 10:22:00'), to_datetime('2024-06-01 10:05:00')))"
        ),
        Value::string("2024-06-01 10:15:00")
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT to_string(time_bucket(INTERVAL 10 MINUTE, to_datetime('2024-06-01 10:02:00'), to_datetime('2024-06-01 10:05:00')))"
        ),
        Value::string("2024-06-01 09:55:00")
    );

    // Calendar month alignment with non-1st-of-month origin.
    assert_eq!(
        scalar(
            &mut db,
            "SELECT to_string(time_bucket(INTERVAL 1 MONTH, to_date('2024-02-10'), to_date('2024-01-15')))"
        ),
        Value::string("2024-01-15")
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT to_string(time_bucket(INTERVAL 1 MONTH, to_date('2024-02-20'), to_date('2024-01-15')))"
        ),
        Value::string("2024-02-15")
    );

    // Sub-second DateTime64(3) bucketing preserves precision.
    assert_eq!(
        scalar(
            &mut db,
            "SELECT to_string(time_bucket(INTERVAL 500 MILLISECOND, to_datetime64('2024-06-01 10:00:01.789', 3)))"
        ),
        Value::string("2024-06-01 10:00:01.500")
    );

    // Integer bucketing with optional origin.
    assert_eq!(
        scalar(&mut db, "SELECT time_bucket(INTERVAL 10 SECOND, 27)"),
        Value::UInt64(20)
    );
    assert_eq!(
        scalar(&mut db, "SELECT time_bucket(INTERVAL 10 SECOND, 27, 5)"),
        Value::UInt64(25)
    );

    // Timezone alignment.
    assert_eq!(
        scalar(
            &mut db,
            "SELECT to_string(time_bucket(INTERVAL 1 DAY, to_datetime('2024-06-01 03:30:00', 'UTC'), 'America/New_York'))"
        ),
        Value::string("2024-05-31 00:00:00")
    );

    // NULL propagation and validation errors.
    assert_eq!(
        scalar(
            &mut db,
            "SELECT time_bucket(INTERVAL 5 MINUTE, CAST(NULL AS Nullable(DateTime)))"
        ),
        Value::Null
    );
    expect_err(
        &mut db,
        "SELECT time_bucket(INTERVAL 0 MINUTE, to_datetime('2024-06-01 00:00:00'))",
        ErrorCode::ArgumentOutOfBound,
    );
    expect_err(
        &mut db,
        "SELECT time_bucket('bad_unit', to_datetime('2024-06-01 00:00:00'))",
        ErrorCode::InvalidArgument,
    );
}

#[test]
fn tumble_and_hop_window_functions() {
    let dir = TempDir::new("tumble_hop");
    let mut db = dir.open();

    // Tumbling windows on DateTime.
    assert_eq!(
        scalar(
            &mut db,
            "SELECT to_string(tumble_start(to_datetime('2024-06-01 10:22:45'), INTERVAL 10 MINUTE))"
        ),
        Value::string("2024-06-01 10:20:00")
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT to_string(tumble_end(to_datetime('2024-06-01 10:22:45'), INTERVAL 10 MINUTE))"
        ),
        Value::string("2024-06-01 10:30:00")
    );

    // Calendar month tumbling window across leap February.
    assert_eq!(
        scalar(
            &mut db,
            "SELECT to_string(tumble_start(to_date('2024-02-15'), INTERVAL 1 MONTH))"
        ),
        Value::string("2024-02-01")
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT to_string(tumble_end(to_date('2024-02-15'), INTERVAL 1 MONTH))"
        ),
        Value::string("2024-03-01")
    );

    // Hopping windows: hop = 5 min, window = 10 min.
    // Interior point 12:12:00 -> earliest covering window is [12:05:00, 12:15:00).
    assert_eq!(
        scalar(
            &mut db,
            "SELECT to_string(hop_start(to_datetime('2024-06-01 12:12:00'), INTERVAL 5 MINUTE, INTERVAL 10 MINUTE))"
        ),
        Value::string("2024-06-01 12:05:00")
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT to_string(hop_end(to_datetime('2024-06-01 12:12:00'), INTERVAL 5 MINUTE, INTERVAL 10 MINUTE))"
        ),
        Value::string("2024-06-01 12:15:00")
    );
    // Exact boundary 12:10:00 -> [12:00, 12:10) excludes 12:10, so earliest covering window is [12:05, 12:15).
    assert_eq!(
        scalar(
            &mut db,
            "SELECT to_string(hop_start(to_datetime('2024-06-01 12:10:00'), INTERVAL 5 MINUTE, INTERVAL 10 MINUTE))"
        ),
        Value::string("2024-06-01 12:05:00")
    );

    // Degenerate hop == window matches tumble_start / tumble_end.
    assert_eq!(
        scalar(
            &mut db,
            "SELECT to_string(hop_start(to_datetime('2024-06-01 12:12:00'), INTERVAL 5 MINUTE, INTERVAL 5 MINUTE))"
        ),
        Value::string("2024-06-01 12:10:00")
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT to_string(hop_end(to_datetime('2024-06-01 12:12:00'), INTERVAL 5 MINUTE, INTERVAL 5 MINUTE))"
        ),
        Value::string("2024-06-01 12:15:00")
    );

    // hop > window is rejected.
    expect_err(
        &mut db,
        "SELECT hop_start(to_datetime('2024-06-01 12:12:00'), INTERVAL 15 MINUTE, INTERVAL 10 MINUTE)",
        ErrorCode::InvalidArgument,
    );
}

// ============================================================================
// 2. Event-analysis aggregates: retention, window_funnel, sequence_*
// ============================================================================

#[test]
fn retention_basic_null_conditions_and_combinators() {
    let dir = TempDir::new("retention");
    let mut db = dir.open();

    db.query(
        "CREATE TABLE cohort (uid Int64, day Nullable(Int64)) ENGINE = ColumnStore ORDER BY uid",
    )
    .unwrap();
    db.query(
        "INSERT INTO cohort VALUES \
         (1, 0), (1, 1), (1, 7), \
         (2, 0), (2, NULL), (2, 7), \
         (3, 1), (3, 7), \
         (4, 0)",
    )
    .unwrap();

    let rows = query_rows(
        &mut db,
        "SELECT uid, retention(day = 0, day = 1, day = 7) AS r \
         FROM cohort GROUP BY uid ORDER BY uid",
    );
    assert_eq!(
        rows,
        vec![
            vec![
                Value::Int64(1),
                Value::Array(Box::new([
                    Value::UInt64(1),
                    Value::UInt64(1),
                    Value::UInt64(1)
                ]))
            ],
            vec![
                Value::Int64(2),
                Value::Array(Box::new([
                    Value::UInt64(1),
                    Value::UInt64(0),
                    Value::UInt64(1)
                ]))
            ],
            vec![
                Value::Int64(3),
                Value::Array(Box::new([
                    Value::UInt64(0),
                    Value::UInt64(0),
                    Value::UInt64(0)
                ]))
            ],
            vec![
                Value::Int64(4),
                Value::Array(Box::new([
                    Value::UInt64(1),
                    Value::UInt64(0),
                    Value::UInt64(0)
                ]))
            ],
        ]
    );

    // -State / -Merge combinator round-trip.
    let merged = query_rows(
        &mut db,
        "SELECT uid, retentionMerge(st) FROM ( \
             SELECT uid, retentionState(day = 0, day = 1, day = 7) AS st FROM cohort GROUP BY uid \
         ) GROUP BY uid ORDER BY uid",
    );
    assert_eq!(merged, rows);
}

#[test]
fn window_funnel_modes_ordering_and_combinators() {
    let dir = TempDir::new("window_funnel");
    let mut db = dir.open();

    db.query(
        "CREATE TABLE funnel_ev (uid Int64, ts Int64, ev String) ENGINE = ColumnStore ORDER BY uid",
    )
    .unwrap();
    // Insert intentionally out-of-order timestamps per user.
    db.query(
        "INSERT INTO funnel_ev VALUES \
         (1, 120, 'buy'), (1, 100, 'view'), (1, 110, 'cart'), \
         (2, 100, 'view'), (2, 110, 'cart'), (2, 200, 'buy'), \
         (3, 10, 'view'), (3, 15, 'cart'), (3, 16, 'cart'), (3, 20, 'buy'), \
         (4, 10, 'view'), (4, 12, 'buy'), (4, 15, 'cart'), (4, 20, 'buy'), \
         (5, 10, 'view'), (5, 10, 'cart'), (5, 15, 'buy')",
    )
    .unwrap();

    // Default mode (window = 30).
    let rows = query_rows(
        &mut db,
        "SELECT uid, window_funnel(30)(ts, ev = 'view', ev = 'cart', ev = 'buy') \
         FROM funnel_ev GROUP BY uid ORDER BY uid",
    );
    assert_eq!(
        rows,
        vec![
            vec![Value::Int64(1), Value::UInt64(3)],
            vec![Value::Int64(2), Value::UInt64(2)], // buy at 200 is outside 100+30
            vec![Value::Int64(3), Value::UInt64(3)],
            vec![Value::Int64(4), Value::UInt64(3)],
            vec![Value::Int64(5), Value::UInt64(3)],
        ]
    );

    // strict_deduplication stops user 3 at step 2 because 'cart' repeated at ts=16.
    assert_eq!(
        scalar(
            &mut db,
            "SELECT window_funnel(30, 'strict_deduplication')(ts, ev = 'view', ev = 'cart', ev = 'buy') \
             FROM funnel_ev WHERE uid = 3"
        ),
        Value::UInt64(2)
    );

    // strict_order stops user 4 at step 1 because 'buy' appeared at ts=12 before 'cart'.
    assert_eq!(
        scalar(
            &mut db,
            "SELECT window_funnel(30, 'strict_order')(ts, ev = 'view', ev = 'cart', ev = 'buy') \
             FROM funnel_ev WHERE uid = 4"
        ),
        Value::UInt64(1)
    );

    // strict_increase stops user 5 at step 1 because 'view' and 'cart' share ts=10.
    assert_eq!(
        scalar(
            &mut db,
            "SELECT window_funnel(30, 'strict_increase')(ts, ev = 'view', ev = 'cart', ev = 'buy') \
             FROM funnel_ev WHERE uid = 5"
        ),
        Value::UInt64(1)
    );

    // strict_once prevents one row matching both c1 and c2 from advancing two steps.
    assert_eq!(
        scalar(
            &mut db,
            "SELECT window_funnel(10, 'strict_once')(ts, ev = 'view', ev = 'view') \
             FROM funnel_ev WHERE uid = 1"
        ),
        Value::UInt64(1)
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT window_funnel(10)(ts, ev = 'view', ev = 'view') \
             FROM funnel_ev WHERE uid = 1"
        ),
        Value::UInt64(2)
    );

    // -State / -Merge combinator round-trip.
    let merged = query_rows(
        &mut db,
        "SELECT uid, window_funnelMerge(30)(st) FROM ( \
             SELECT uid, window_funnelState(30)(ts, ev = 'view', ev = 'cart', ev = 'buy') AS st \
             FROM funnel_ev GROUP BY uid \
         ) GROUP BY uid ORDER BY uid",
    );
    assert_eq!(merged, rows);

    // Error cases.
    expect_err(
        &mut db,
        "SELECT window_funnel('not_a_number')(ts, ev = 'view') FROM funnel_ev",
        ErrorCode::InvalidArgument,
    );
    expect_err(
        &mut db,
        "SELECT window_funnel(ts, ev = 'view') FROM funnel_ev",
        ErrorCode::WrongArgumentCount,
    );
    expect_err(
        &mut db,
        "SELECT window_funnel(10, 'bogus_mode')(ts, ev = 'view') FROM funnel_ev",
        ErrorCode::InvalidArgument,
    );
}

#[test]
fn sequence_match_count_and_next_node() {
    let dir = TempDir::new("sequence");
    let mut db = dir.open();

    db.query("CREATE TABLE seq_ev (uid Int64, ts Int64, ev String) ENGINE = MemoryStore")
        .unwrap();
    db.query(
        "INSERT INTO seq_ev VALUES \
         (1, 10, 'A'), (1, 15, 'X'), (1, 25, 'B'), (1, 40, 'A'), (1, 42, 'B'), \
         (2, 10, 'home'), (2, 20, 'cart'), (2, 30, 'checkout'), (2, 40, 'cart'), (2, 50, 'thanks')",
    )
    .unwrap();

    // Adjacent (?1)(?2) matches the second A->B pair at ts=40,42.
    assert_eq!(
        scalar(
            &mut db,
            "SELECT sequence_match('(?1)(?2)')(ts, ev = 'A', ev = 'B') FROM seq_ev WHERE uid = 1"
        ),
        Value::UInt64(1)
    );
    // Single wildcard (?1).(?2) matches A(10), X(15), B(25).
    assert_eq!(
        scalar(
            &mut db,
            "SELECT sequence_match('(?1).(?2)')(ts, ev = 'A', ev = 'B') FROM seq_ev WHERE uid = 1"
        ),
        Value::UInt64(1)
    );
    // Time constraint (?1)(?t>=10).*(?2) matches A(10)->B(25) (delta=15 >= 10),
    // while (?1)(?t>=10)(?2) does NOT match because the only adjacent A->B has delta=2.
    assert_eq!(
        scalar(
            &mut db,
            "SELECT sequence_match('(?1)(?t>=10).*(?2)')(ts, ev = 'A', ev = 'B') FROM seq_ev WHERE uid = 1"
        ),
        Value::UInt64(1)
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT sequence_match('(?1)(?t>=10)(?2)')(ts, ev = 'A', ev = 'B') FROM seq_ev WHERE uid = 1"
        ),
        Value::UInt64(0)
    );

    // sequence_count counts non-overlapping matches: 2 for (?1).*(?2), 1 for (?1)(?2).
    assert_eq!(
        scalar(
            &mut db,
            "SELECT sequence_count('(?1).*(?2)')(ts, ev = 'A', ev = 'B') FROM seq_ev WHERE uid = 1"
        ),
        Value::UInt64(2)
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT sequence_count('(?1)(?2)')(ts, ev = 'A', ev = 'B') FROM seq_ev WHERE uid = 1"
        ),
        Value::UInt64(1)
    );

    // sequence_next_node: forward/head, forward/first_match, forward/last_match, backward/tail.
    assert_eq!(
        scalar(
            &mut db,
            "SELECT sequence_next_node('forward', 'head')(ts, ev, ev = 'home', ev = 'cart') \
             FROM seq_ev WHERE uid = 2"
        ),
        Value::string("checkout")
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT sequence_next_node('forward', 'first_match')(ts, ev, ev = 'cart') \
             FROM seq_ev WHERE uid = 2"
        ),
        Value::string("checkout")
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT sequence_next_node('forward', 'last_match')(ts, ev, ev = 'cart') \
             FROM seq_ev WHERE uid = 2"
        ),
        Value::string("thanks")
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT sequence_next_node('backward', 'tail')(ts, ev, ev = 'thanks', ev = 'cart') \
             FROM seq_ev WHERE uid = 2"
        ),
        Value::string("checkout")
    );
    // Match at the very end has no next node -> NULL.
    assert_eq!(
        scalar(
            &mut db,
            "SELECT sequence_next_node('forward', 'first_match')(ts, ev, ev = 'thanks') \
             FROM seq_ev WHERE uid = 2"
        ),
        Value::Null
    );

    // State/Merge round-trip on sequence_next_node and sequence_count.
    assert_eq!(
        scalar(
            &mut db,
            "SELECT sequence_next_nodeMerge('forward', 'last_match')(st) FROM ( \
                 SELECT sequence_next_nodeState('forward', 'last_match')(ts, ev, ev = 'cart') AS st \
                 FROM seq_ev WHERE uid = 2 \
             )"
        ),
        Value::string("thanks")
    );
    assert_eq!(
        scalar(
            &mut db,
            "SELECT sequence_countMerge('(?1).*(?2)')(st) FROM ( \
                 SELECT sequence_countState('(?1).*(?2)')(ts, ev = 'A', ev = 'B') AS st \
                 FROM seq_ev WHERE uid = 1 \
             )"
        ),
        Value::UInt64(2)
    );

    // Error cases.
    expect_err(
        &mut db,
        "SELECT sequence_match('(?3)')(ts, ev = 'A', ev = 'B') FROM seq_ev",
        ErrorCode::InvalidArgument,
    );
    expect_err(
        &mut db,
        "SELECT sequence_match('(?t>=5)(?1)')(ts, ev = 'A') FROM seq_ev",
        ErrorCode::InvalidArgument,
    );
    expect_err(
        &mut db,
        "SELECT sequence_next_node('forward', 'tail')(ts, ev, ev = 'A') FROM seq_ev",
        ErrorCode::InvalidArgument,
    );
    expect_err(
        &mut db,
        "SELECT sequence_next_node('backward', 'head')(ts, ev, ev = 'A') FROM seq_ev",
        ErrorCode::InvalidArgument,
    );
}

// ============================================================================
// 3. ORDER BY ... WITH FILL, STALENESS, INTERPOLATE, LOCF
// ============================================================================

#[test]
fn with_fill_numeric_asc_desc_and_empty_range() {
    let dir = TempDir::new("with_fill_num");
    let mut db = dir.open();

    db.query("CREATE TABLE series (x Int64, v Int64) ENGINE = ColumnStore ORDER BY x")
        .unwrap();
    db.query("INSERT INTO series VALUES (2, 20), (5, 50)")
        .unwrap();

    // Basic ASC gap fill with FROM/TO/STEP.
    let rows = query_rows(
        &mut db,
        "SELECT x, v FROM series ORDER BY x ASC WITH FILL FROM 1 TO 7 STEP 1",
    );
    assert_eq!(
        rows,
        vec![
            vec![Value::Int64(1), Value::Int64(0)],
            vec![Value::Int64(2), Value::Int64(20)],
            vec![Value::Int64(3), Value::Int64(0)],
            vec![Value::Int64(4), Value::Int64(0)],
            vec![Value::Int64(5), Value::Int64(50)],
            vec![Value::Int64(6), Value::Int64(0)],
        ]
    );

    // DESC gap fill with negative step.
    let desc_rows = query_rows(
        &mut db,
        "SELECT x, v FROM series ORDER BY x DESC WITH FILL FROM 6 TO 0 STEP -2",
    );
    assert_eq!(
        desc_rows,
        vec![
            vec![Value::Int64(6), Value::Int64(0)],
            vec![Value::Int64(5), Value::Int64(50)],
            vec![Value::Int64(3), Value::Int64(0)],
            vec![Value::Int64(2), Value::Int64(20)],
        ]
    );

    // Empty input with FROM and TO synthesizes the full [FROM, TO) range.
    let empty_rows = query_rows(
        &mut db,
        "SELECT x, v FROM series WHERE x > 100 ORDER BY x WITH FILL FROM 1 TO 4 STEP 1",
    );
    assert_eq!(
        empty_rows,
        vec![
            vec![Value::Int64(1), Value::Int64(0)],
            vec![Value::Int64(2), Value::Int64(0)],
            vec![Value::Int64(3), Value::Int64(0)],
        ]
    );

    // Streaming LIMIT stops early over a huge WITH FILL range.
    let limited = query_rows(
        &mut db,
        "SELECT x FROM series WHERE x > 100 ORDER BY x WITH FILL FROM 1 TO 10000000 STEP 1 LIMIT 4",
    );
    assert_eq!(
        limited,
        vec![
            vec![Value::Int64(1)],
            vec![Value::Int64(2)],
            vec![Value::Int64(3)],
            vec![Value::Int64(4)],
        ]
    );

    // EXPLAIN reports the Fill operator.
    let explain = query_rows(
        &mut db,
        "EXPLAIN SELECT x, v FROM series ORDER BY x WITH FILL STEP 1",
    );
    let plan_text: String = explain
        .into_iter()
        .filter_map(|r| r.into_iter().next())
        .filter_map(|v| {
            v.as_bytes()
                .map(|b| String::from_utf8_lossy(b).into_owned())
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan_text.contains("Fill"),
        "expected Fill in EXPLAIN:\n{plan_text}"
    );
}

#[test]
fn with_fill_datetime_staleness_interpolate_and_locf() {
    let dir = TempDir::new("with_fill_ts");
    let mut db = dir.open();

    db.query(
        "CREATE TABLE sensors (sensor String, ts DateTime, temp Nullable(Int64)) ENGINE = MemoryStore",
    )
    .unwrap();
    db.query(
        "INSERT INTO sensors VALUES \
         ('A', '2024-06-01 12:00:00', 10), \
         ('A', '2024-06-01 12:00:10', 15), \
         ('A', '2024-06-01 12:00:50', 20), \
         ('B', '2024-06-01 12:00:00', 100), \
         ('B', '2024-06-01 12:00:10', NULL), \
         ('B', '2024-06-01 12:00:30', 120)",
    )
    .unwrap();

    // STALENESS halts synthetic rows past last_real + 20s (both mid-gap and trailing TO),
    // and partition prefix `sensor` isolates LOCF state per sensor.
    let rows = query_rows(
        &mut db,
        "SELECT sensor, to_string(ts), temp FROM ( \
             SELECT sensor, ts, temp FROM sensors \
             WHERE sensor = 'A' \
             ORDER BY sensor ASC, ts ASC WITH FILL TO '2024-06-01 12:05:00' STEP INTERVAL 10 SECOND STALENESS INTERVAL 20 SECOND \
             INTERPOLATE (temp AS LOCF) \
         )",
    );
    assert_eq!(
        rows,
        vec![
            vec![
                Value::string("A"),
                Value::string("2024-06-01 12:00:00"),
                Value::Int64(10)
            ],
            vec![
                Value::string("A"),
                Value::string("2024-06-01 12:00:10"),
                Value::Int64(15)
            ],
            vec![
                Value::string("A"),
                Value::string("2024-06-01 12:00:20"),
                Value::Int64(15)
            ],
            vec![
                Value::string("A"),
                Value::string("2024-06-01 12:00:30"),
                Value::Int64(15)
            ],
            // 12:00:40 exceeds 12:00:10 + 20s staleness -> omitted!
            vec![
                Value::string("A"),
                Value::string("2024-06-01 12:00:50"),
                Value::Int64(20)
            ],
            vec![
                Value::string("A"),
                Value::string("2024-06-01 12:01:00"),
                Value::Int64(20)
            ],
            vec![
                Value::string("A"),
                Value::string("2024-06-01 12:01:10"),
                Value::Int64(20)
            ],
            // 12:01:20 exceeds 12:00:50 + 20s staleness -> halted!
        ]
    );

    // LOCF carries forward the last non-NULL observation across an intermediate NULL real row,
    // whereas plain `INTERPOLATE (temp)` carries the immediately preceding row (NULL).
    let locf_rows = query_rows(
        &mut db,
        "SELECT to_string(ts), temp FROM ( \
             SELECT ts, temp FROM sensors WHERE sensor = 'B' \
             ORDER BY ts WITH FILL STEP INTERVAL 10 SECOND INTERPOLATE (temp AS LOCF) \
         )",
    );
    assert_eq!(
        locf_rows,
        vec![
            vec![Value::string("2024-06-01 12:00:00"), Value::Int64(100)],
            vec![Value::string("2024-06-01 12:00:10"), Value::Null],
            vec![Value::string("2024-06-01 12:00:20"), Value::Int64(100)],
            vec![Value::string("2024-06-01 12:00:30"), Value::Int64(120)],
        ]
    );

    let prev_rows = query_rows(
        &mut db,
        "SELECT to_string(ts), temp FROM ( \
             SELECT ts, temp FROM sensors WHERE sensor = 'B' \
             ORDER BY ts WITH FILL STEP INTERVAL 10 SECOND INTERPOLATE (temp) \
         )",
    );
    assert_eq!(
        prev_rows,
        vec![
            vec![Value::string("2024-06-01 12:00:00"), Value::Int64(100)],
            vec![Value::string("2024-06-01 12:00:10"), Value::Null],
            vec![Value::string("2024-06-01 12:00:20"), Value::Null],
            vec![Value::string("2024-06-01 12:00:30"), Value::Int64(120)],
        ]
    );

    // Expression interpolation `INTERPOLATE (temp AS coalesce(temp, 0) + 1)` steps per synthetic row.
    let expr_rows = query_rows(
        &mut db,
        "SELECT to_string(ts), temp FROM ( \
             SELECT ts, temp FROM sensors WHERE sensor = 'A' AND ts <= '2024-06-01 12:00:50' \
             ORDER BY ts WITH FILL STEP INTERVAL 10 SECOND INTERPOLATE (temp AS coalesce(temp, 0) + 1) \
         )",
    );
    assert_eq!(
        expr_rows,
        vec![
            vec![Value::string("2024-06-01 12:00:00"), Value::Int64(10)],
            vec![Value::string("2024-06-01 12:00:10"), Value::Int64(15)],
            vec![Value::string("2024-06-01 12:00:20"), Value::Int64(16)],
            vec![Value::string("2024-06-01 12:00:30"), Value::Int64(17)],
            vec![Value::string("2024-06-01 12:00:40"), Value::Int64(18)],
            vec![Value::string("2024-06-01 12:00:50"), Value::Int64(20)],
        ]
    );

    // Multi-partition isolation: sensor A's last value never leaks into sensor B's leading fill.
    let multi_part = query_rows(
        &mut db,
        "SELECT sensor, to_string(ts), temp FROM ( \
             SELECT sensor, ts, temp FROM sensors \
             WHERE ts <= '2024-06-01 12:00:10' \
             ORDER BY sensor ASC, ts ASC WITH FILL FROM '2024-06-01 11:59:50' TO '2024-06-01 12:00:20' STEP INTERVAL 10 SECOND \
             INTERPOLATE (temp AS LOCF) \
         )",
    );
    // Sensor B's leading row at 11:59:50 must be NULL, NOT sensor A's 15!
    assert_eq!(
        multi_part[3],
        vec![
            Value::string("B"),
            Value::string("2024-06-01 11:59:50"),
            Value::Null
        ]
    );
}

#[test]
fn with_fill_nested_prepared_tx_errors_and_catalog() {
    let dir = TempDir::new("with_fill_misc");
    let mut db = dir.open();

    db.query("CREATE TABLE grid (d Int64, h Int64, v Int64) ENGINE = ColumnStore ORDER BY (d, h)")
        .unwrap();

    // MVCC transaction read-your-own-writes with WITH FILL.
    db.query("BEGIN").unwrap();
    db.query("INSERT INTO grid VALUES (1, 0, 10), (3, 1, 30)")
        .unwrap();
    let tx_rows = query_rows(
        &mut db,
        "SELECT d, h, v FROM grid \
         ORDER BY d WITH FILL FROM 1 TO 4 STEP 1, h WITH FILL FROM 0 TO 2 STEP 1 \
         INTERPOLATE (v AS LOCF)",
    );
    assert_eq!(
        tx_rows,
        vec![
            vec![Value::Int64(1), Value::Int64(0), Value::Int64(10)],
            vec![Value::Int64(1), Value::Int64(1), Value::Int64(10)],
            vec![Value::Int64(2), Value::Int64(0), Value::Int64(10)],
            vec![Value::Int64(2), Value::Int64(1), Value::Int64(10)],
            vec![Value::Int64(3), Value::Int64(0), Value::Int64(10)],
            vec![Value::Int64(3), Value::Int64(1), Value::Int64(30)],
        ]
    );
    db.query("COMMIT").unwrap();

    // Prepared statement with bind parameters in WITH FILL bounds.
    db.query("PREPARE fill_q(Int64, Int64, Int64) AS SELECT d, v FROM grid WHERE h = 0 ORDER BY d WITH FILL FROM $1 TO $2 STEP $3")
        .unwrap();
    let prep_rows = query_rows(&mut db, "EXECUTE fill_q(1, 4, 1)");
    assert_eq!(
        prep_rows,
        vec![
            vec![Value::Int64(1), Value::Int64(10)],
            vec![Value::Int64(2), Value::Int64(0)],
            vec![Value::Int64(3), Value::Int64(0)],
        ]
    );
    db.query("DEALLOCATE PREPARE fill_q").unwrap();

    // Validation errors.
    expect_err(
        &mut db,
        "SELECT d FROM grid ORDER BY d ASC WITH FILL STEP 0",
        ErrorCode::InvalidArgument,
    );
    expect_err(
        &mut db,
        "SELECT d FROM grid ORDER BY d ASC WITH FILL STEP -1",
        ErrorCode::InvalidArgument,
    );
    expect_err(
        &mut db,
        "SELECT d FROM grid ORDER BY d DESC WITH FILL STEP 1",
        ErrorCode::InvalidArgument,
    );
    expect_err(
        &mut db,
        "SELECT d, v FROM grid ORDER BY d WITH FILL STEP 1 INTERPOLATE (d AS 0)",
        ErrorCode::InvalidArgument,
    );
    expect_err(
        &mut db,
        "SELECT 'abc' AS s ORDER BY s WITH FILL",
        ErrorCode::IllegalTypeOfArgument,
    );

    // All 10 new Phase 4B functions appear in system.sql_functions.
    let funcs = query_rows(
        &mut db,
        "SELECT function_name FROM system.sql_functions WHERE function_name IN ( \
            'time_bucket', 'tumble_start', 'tumble_end', 'hop_start', 'hop_end', \
            'retention', 'window_funnel', 'sequence_match', 'sequence_count', 'sequence_next_node' \
         ) ORDER BY function_name",
    );
    assert_eq!(funcs.len(), 10);
}

#[test]
fn with_fill_handles_non_finite_float_keys_and_rejects_non_finite_bounds() {
    let dir = TempDir::new("with_fill_non_finite");
    let mut db = dir.open();

    db.query("CREATE TABLE fvals (x Float64, v Int64) ENGINE = ColumnStore ORDER BY x")
        .unwrap();
    db.query(
        "INSERT INTO fvals VALUES \
         (CAST('-inf' AS Float64), 1), \
         (1.0, 10), \
         (3.0, 30), \
         (CAST('inf' AS Float64), 2), \
         (CAST('nan' AS Float64), 3)",
    )
    .unwrap();

    // Non-finite input keys (`-inf`, `+inf`, `NaN`) must not hang gap generation:
    // finite gaps (`1.0 -> 3.0`) fill normally, `FROM`/`TO` close cleanly around non-finite keys.
    let rows = query_rows(
        &mut db,
        "SELECT x, v FROM fvals ORDER BY x ASC WITH FILL FROM 0.0 TO 5.0 STEP 1.0",
    );
    assert_eq!(rows.len(), 8);
    assert_eq!(rows[0][0], Value::Float64(f64::NEG_INFINITY));
    assert_eq!(rows[1], vec![Value::Float64(0.0), Value::Int64(0)]);
    assert_eq!(rows[2], vec![Value::Float64(1.0), Value::Int64(10)]);
    assert_eq!(rows[3], vec![Value::Float64(2.0), Value::Int64(0)]);
    assert_eq!(rows[4], vec![Value::Float64(3.0), Value::Int64(30)]);
    assert_eq!(rows[5], vec![Value::Float64(4.0), Value::Int64(0)]);
    assert_eq!(rows[6][0], Value::Float64(f64::INFINITY));
    assert!(rows[7][0].as_f64().is_some_and(f64::is_nan));

    // Non-finite `FROM` / `TO` bounds must fail fast with InvalidArgument instead of looping.
    for sql in [
        "SELECT x FROM fvals ORDER BY x WITH FILL TO CAST('nan' AS Float64) STEP 1.0",
        "SELECT x FROM fvals ORDER BY x WITH FILL TO CAST('inf' AS Float64) STEP 1.0",
        "SELECT x FROM fvals ORDER BY x WITH FILL FROM CAST('-inf' AS Float64) TO 5.0 STEP 1.0",
        "SELECT x FROM fvals ORDER BY x WITH FILL FROM CAST('nan' AS Float64) TO 5.0 STEP 1.0",
    ] {
        expect_err(&mut db, sql, ErrorCode::InvalidArgument);
    }
}
