/*!
 * `MergeColumns` scans skip what a statement does not need (Phase 2.5, 3): the granules
 * outside the key ranges its `WHERE` gives, the granules whose every row a delete mask
 * removes, and the columns no clause reads. The engine
 * is registered with an observer that counts the granules each scan selects and records
 * the columns each scan reads; every query's rows are checked as well. A mutation is no
 * scan: the columns it leaves alone are told by damaging their files.
 */

mod test_paths;

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use coordinator::ErrorCode;
use coordinator_engine::{Engine, EngineRegistry};
use coordinator_storage_mergecolumns::{MergeColumnsEngine, Observer};
use coordinator_types::Value;

/** What the scans of one database did since the last [`Watch::reset`]. */
#[derive(Default)]
struct Watch {
    decoded: Mutex<Vec<(String, u64)>>,
    /** The granules the scans selected, over every part. */
    granules: AtomicU64,
    /** Each scan's table and the stored columns it read. */
    columns: Mutex<Vec<(String, Vec<usize>)>>,
    stages: Mutex<Vec<Vec<usize>>>,
    /** The granules actually loaded by mutation predicate scans and column rewrites. */
    mutation_granules: AtomicU64,
}

impl Observer for Watch {
    fn block_decoded(&self, path: &str, offset: u64) {
        self.decoded.lock().unwrap().push((path.into(), offset));
    }

    fn granules_selected(&self, _table: &str, granules: u64) {
        self.granules.fetch_add(granules, Ordering::Relaxed);
    }

    fn columns_read(&self, table: &str, positions: &[usize]) {
        self.columns
            .lock()
            .unwrap()
            .push((table.to_string(), positions.to_vec()));
    }

    fn granule_columns_read(&self, _table: &str, positions: &[usize]) {
        self.stages.lock().unwrap().push(positions.to_vec());
    }

    fn mutation_granule_read(&self, _table: &str, _granule: u64) {
        self.mutation_granules.fetch_add(1, Ordering::Relaxed);
    }
}

impl Watch {
    /** Forget what the scans did so far. */
    fn reset(&self) {
        self.granules.store(0, Ordering::Relaxed);
        self.columns.lock().unwrap().clear();
        self.stages.lock().unwrap().clear();
        self.mutation_granules.store(0, Ordering::Relaxed);
    }

    /** The granules selected since the last reset. */
    fn granules(&self) -> u64 {
        self.granules.load(Ordering::Relaxed)
    }

    /** The distinct `(table, columns)` the scans read since the last reset, sorted. */
    fn columns(&self) -> Vec<(String, Vec<usize>)> {
        let mut seen = self.columns.lock().unwrap().clone();
        seen.sort();
        seen.dedup();
        seen
    }
}

/** A database whose `MergeColumns` engine reports to a new [`Watch`]. */
fn open() -> (Box<dyn Engine>, Arc<Watch>) {
    let watch = Arc::new(Watch::default());
    let mut registry = EngineRegistry::new();
    registry
        .register(Arc::new(MergeColumnsEngine::with_observer(watch.clone())))
        .expect("the registry has one MergeColumns engine");
    let db = coordinator_engine::open_in_memory_with(Arc::new(registry)).expect("open in memory");
    (db, watch)
}

/** Run each statement of `sql`. */
fn run(db: &mut Box<dyn Engine>, sql: &[&str]) {
    for statement in sql {
        db.execute(statement)
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
}

/** The rows of `sql`, each value rendered and the values joined by `|`. */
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

/** The numbers `0..1000`, as a query of one column `n`. */
const THOUSAND: &str = "(WITH RECURSIVE c(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM c WHERE n < 999) SELECT n FROM c)";

/**
 * `t(k, s, v)` sorted by `(k, s)`, ten rows a granule: the rows `(i, to_string(i), 2 * i)`
 * for `i` in `0..1000` as one part of 100 granules, so granule `g` holds `k` from `10 g`
 * to `10 g + 9`.
 */
fn thousand_rows() -> (Box<dyn Engine>, Arc<Watch>) {
    let (mut db, watch) = open();
    fill_thousand_rows(&mut db);
    (db, watch)
}

/** Create and fill the table `t` of [`thousand_rows`] in `db`. */
fn fill_thousand_rows(db: &mut Box<dyn Engine>) {
    run(
        db,
        &[
            "CREATE TABLE t(k Int64, s String, v Int64) ENGINE = MergeColumns ORDER BY (k, s) \
             SETTINGS index_step = 10",
            &format!("INSERT INTO t SELECT n, to_string(n), 2 * n FROM {THOUSAND} c"),
        ],
    );
}

/** Compare derived calendar ranges with the same expression on an unindexed copy of
 * the timestamp. Local days at the two clock changes have different lengths. */
#[test]
fn calendar_ranges_prune_granules_and_keep_local_day_boundaries() {
    let (mut db, watch) = open();
    run(
        &mut db,
        &[
            "SET max_workers = 1",
            "CREATE TABLE days(tenant UInt8, ts DateTime('UTC'), copy DateTime('UTC'), n UInt64)
         ENGINE = MergeColumns ORDER BY (tenant, ts) SETTINGS index_step = 4",
            "INSERT INTO days SELECT 1, to_datetime(1709769600 + number * 3600, 'UTC'),
         to_datetime(1709769600 + number * 3600, 'UTC'), number FROM numbers(200)",
            "INSERT INTO days SELECT 1, to_datetime(1730419200 + number * 3600, 'UTC'),
         to_datetime(1730419200 + number * 3600, 'UTC'), number FROM numbers(200)",
        ],
    );
    watch.reset();
    assert_eq!(
        rows(
            &mut db,
            "SELECT count() FROM days WHERE tenant = 1 AND
        to_date(ts) BETWEEN to_date('2024-03-10') AND to_date('2024-03-11')"
        ),
        ["48"]
    );
    assert!((1..20).contains(&watch.granules()));
    for (day, hours) in [("2024-03-10", 23), ("2024-11-03", 25)] {
        for (function, value) in [
            ("to_date", format!("to_date('{day}')")),
            (
                "start_of_day",
                format!("to_datetime('{day} 00:00:00', 'America/New_York')"),
            ),
        ] {
            for op in ["=", ">", ">=", "<", "<="] {
                let query = |column: &str| {
                    format!(
                        "SELECT count(), sum(n) FROM days WHERE tenant = 1 AND
                     {value} {op} {function}({column}, 'America/New_York')"
                    )
                };
                watch.reset();
                let expected = rows(&mut db, &query("copy"));
                let all = watch.granules();
                watch.reset();
                assert_eq!(
                    rows(&mut db, &query("ts")),
                    expected,
                    "{function} {day} {op}"
                );
                if op == "=" {
                    assert!(expected[0].starts_with(&format!("{hours}|")));
                    assert!(watch.granules() < all / 2, "{function} {day}");
                }
            }
        }
    }
}

/** A signed timestamp may wrap when converted to Date. A calendar bound later in
 * WHERE must also leave errors raised by the preceding conjunct observable. */
#[test]
fn calendar_ranges_preserve_wrapped_dates_and_earlier_errors() {
    let (mut db, _) = open();
    run(
        &mut db,
        &[
            "CREATE TABLE precise(ts DateTime64(3, 'UTC')) ENGINE = MergeColumns ORDER BY ts
         SETTINGS index_step = 1",
            "INSERT INTO precise VALUES ('1970-01-02 00:00:00.001'),('2149-06-08 00:00:00.001')",
            "CREATE TABLE fallible(ts DateTime('UTC'), s String) ENGINE = MergeColumns ORDER BY ts",
            "INSERT INTO fallible VALUES ('2024-01-01 00:00:00','bad')",
        ],
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT count() FROM precise WHERE to_date(ts) = to_date('1970-01-02')"
        ),
        ["2"]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT count() FROM precise WHERE start_of_day(ts) = to_datetime('1970-01-02 00:00:00','UTC')"
        ),
        ["1"]
    );
    let first = "SELECT s FROM fallible WHERE to_uint64(s) = 1";
    let error = db.query(first).unwrap_err().error_code();
    let sql = format!("{first} AND to_date(ts) = to_date('2024-02-01')");
    assert_eq!(db.query(&sql).unwrap_err().error_code(), error);
}

#[test]
fn zero_precision_calendar_ranges_accept_arbitrary_binary_ticks() {
    let (mut db, watch) = open();
    run(
        &mut db,
        &[
            "SET max_workers = 1",
            "CREATE TABLE raw_ticks(ts DateTime64(0), enabled UInt8)
             ENGINE = MergeColumns ORDER BY ts SETTINGS index_step = 1",
            "INSERT INTO raw_ticks SELECT ts, 0 FROM format(binary_rows, 'ts DateTime64(0)', x'0000000000000080')",
            "INSERT INTO raw_ticks VALUES ('1999-01-01 00:00:00', 1), ('2030-01-01 00:00:00', 1)",
        ],
    );
    assert_eq!(
        db.query("SELECT ts FROM raw_ticks WHERE enabled = 0")
            .unwrap()
            .rows,
        [vec![Value::Int64(i64::MIN)]]
    );
    // Filter the extreme row before rounding it. Both debug and release builds
    // must visit its granule, since rounding arbitrary whole seconds can overflow.
    watch.reset();
    assert_eq!(
        rows(
            &mut db,
            "SELECT count() FROM raw_ticks WHERE enabled = 1 AND
              start_of_day(ts) >= to_datetime('2024-01-01 00:00:00')"
        ),
        ["1"]
    );
    assert_eq!(watch.granules(), 3);
}

#[test]
fn ranked_payloads_use_the_same_part_directory_as_their_keys() {
    let (mut db, _) = open();
    run(
        &mut db,
        &["CREATE TABLE addressed(k UInt64, copy UInt64, id UInt64)
         ENGINE = MergeColumns ORDER BY k SETTINGS index_step = 1,
         max_merge_bytes = 1, max_merge_bytes_when_busy = 1"],
    );
    for i in (0..32).rev() {
        let insert = format!(
            "INSERT INTO addressed VALUES ({0},{0},{1}),({2},{2},{3})",
            i * 10,
            i * 2,
            i * 10 + 10,
            i * 2 + 1
        );
        run(&mut db, &[&insert]);
    }
    for order in ["k, id", "id DESC"] {
        let query = |column| {
            format!(
                "SELECT k,id FROM addressed WHERE {column} IN (50,70,80)
                                     ORDER BY {order} LIMIT 4 OFFSET 1"
            )
        };
        let expected = rows(&mut db, &query("copy"));
        assert_eq!(expected.len(), 4);
        assert_eq!(rows(&mut db, &query("k")), expected);
    }
}

/** Both branches keep their own granularity. A missing or outdated branch must keep its candidates. */
#[test]
fn skipping_indexes_combine_disjunctions_and_preserve_unindexed_rows() {
    let (mut db, watch) = open();
    run(
        &mut db,
        &[
            "SET wait_for_mutations = 2",
            "CREATE TABLE events(id UInt64, status String, region String, \
         INDEX by_status status TYPE set(2), INDEX by_region region TYPE minmax GRANULARITY 2) \
         ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 1",
            "INSERT INTO events VALUES (1,'ok','US'), (2,'ok','US'), (3,'ok','EU'), (4,'ok','EU'), \
         (5,'paid','US'), (6,'ok','US'), (7,'paid','EU'), (8,'ok','EU')",
        ],
    );
    let query = "SELECT id FROM events WHERE status = 'paid' OR region = 'EU' ORDER BY id";
    for workers in [1, 4] {
        run(
            &mut db,
            &[&format!(
                "SET max_workers = {workers}, merge_min_rows_per_task = 2"
            )],
        );
        watch.reset();
        assert_eq!(rows(&mut db, query), ["3", "4", "5", "7", "8"]);
        assert_eq!(watch.granules(), 5);
    }
    assert!(
        rows(&mut db, &format!("EXPLAIN {query}"))
            .iter()
            .any(|line| line == "Index events.(by_status OR by_region): granules 8 -> 5")
    );
    run(&mut db, &["UPDATE events SET status = 'paid' WHERE id = 1"]);
    assert_eq!(rows(&mut db, query), ["1", "3", "4", "5", "7", "8"]);
    run(&mut db, &["CHANGE TABLE events CLEAR INDEX by_region"]);
    watch.reset();
    assert_eq!(rows(&mut db, query), ["1", "3", "4", "5", "7", "8"]);
    assert_eq!(watch.granules(), 8);
}

/** A constant block may be skipped for inequality. Byte-prefix bounds also cover escaped LIKE literals. */
#[test]
fn skipping_indexes_prune_inequality_and_literal_prefixes() {
    let (mut db, watch) = open();
    run(
        &mut db,
        &[
            "CREATE TABLE tags(id UInt64, tag Nullable(String), INDEX by_tag tag TYPE minmax) \
         ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 2",
            "INSERT INTO tags VALUES (1,'ok'),(2,'ok'),(3,'abc'),(4,'abc_x'),(5,'xyz'),(6,NULL)",
        ],
    );
    for (condition, expected, granules) in [
        ("tag != 'ok'", vec!["3", "4", "5"], 2),
        ("starts_with(tag,'abc')", vec!["3", "4"], 1),
        ("tag LIKE 'abc%'", vec!["3", "4"], 1),
        ("tag LIKE 'abc!_%' ESCAPE '!'", vec!["4"], 1),
        ("tag LIKE '%bc%'", vec!["3", "4"], 3),
        ("tag NOT LIKE 'abc%'", vec!["1", "2", "5"], 3),
    ] {
        watch.reset();
        assert_eq!(
            rows(
                &mut db,
                &format!("SELECT id FROM tags WHERE {condition} ORDER BY id")
            ),
            expected,
            "{condition}"
        );
        assert_eq!(watch.granules(), granules, "{condition}");
    }
}

#[test]
fn skipping_indexes_stream_across_empty_batches_and_stop_at_limit() {
    let (mut db, watch) = open();
    run(
        &mut db,
        &[
            "SET max_workers = 1",
            "CREATE TABLE events(id UInt64, tag UInt64, INDEX by_tag tag TYPE minmax) \
         ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 1",
            "INSERT INTO events SELECT number, number FROM numbers(2051)",
        ],
    );
    watch.reset();
    assert_eq!(
        rows(&mut db, "SELECT id FROM events WHERE tag >= 0 LIMIT 1"),
        ["0"]
    );
    assert!((1..2051).contains(&watch.granules()));
    for workers in [1, 4] {
        run(
            &mut db,
            &[&format!(
                "SET max_workers = {workers}, merge_min_rows_per_task = 1300"
            )],
        );
        watch.reset();
        assert_eq!(
            rows(
                &mut db,
                "SELECT id FROM events WHERE tag IN (1024,2048,2050) ORDER BY id"
            ),
            ["1024", "2048", "2050"]
        );
        assert_eq!(watch.granules(), 3);
    }
}

#[test]
fn each_predicate_form_selects_the_granules_its_key_range_can_hold() {
    let (mut db, watch) = thousand_rows();
    // (query, rows, granules). A key value on a granule boundary (500) may also end the
    // granule before it, so it selects two.
    let cases: &[(&str, &[&str], u64)] = &[
        ("SELECT count() FROM t", &["1000"], 100),
        ("SELECT v FROM t WHERE k = 505", &["1010"], 1),
        ("SELECT v FROM t WHERE 505 = k", &["1010"], 1),
        ("SELECT v FROM t WHERE k = 500", &["1000"], 2),
        (
            "SELECT v FROM t WHERE k IN (5, 505, 905) ORDER BY v",
            &["10", "1010", "1810"],
            3,
        ),
        ("SELECT v FROM t WHERE k IN (5, NULL)", &["10"], 1),
        (
            "SELECT count(), sum(k) FROM t WHERE k BETWEEN 100 AND 199",
            &["100|14950"],
            11,
        ),
        ("SELECT count() FROM t WHERE k > 990", &["9"], 1),
        ("SELECT count() FROM t WHERE k < 10", &["10"], 1),
        ("SELECT count() FROM t WHERE 10 > k", &["10"], 1),
        ("SELECT count() FROM t WHERE k >= 1.5 AND k < 3", &["1"], 1),
        ("SELECT v FROM t WHERE k = 5 AND s = '5'", &["10"], 1),
        ("SELECT v FROM t WHERE k = 5 AND s > '4'", &["10"], 1),
        ("SELECT v FROM t WHERE k = abs(-5)", &["10"], 1),
        // `= NULL` passes no row: the scan does not start.
        ("SELECT count() FROM t WHERE k = NULL", &["0"], 0),
        (
            "SELECT v FROM t WHERE k = 5 OR k = 6 ORDER BY v",
            &["10", "12"],
            1,
        ),
        // Forms that say nothing of the leading key column read every granule.
        ("SELECT v FROM t WHERE s = '5'", &["10"], 100),
        ("SELECT v FROM t WHERE k + 0 = 5", &["10"], 100),
        ("SELECT count() FROM t WHERE k NOT IN (1, 2)", &["998"], 100),
        ("SELECT count() FROM t WHERE k = 5.5", &["0"], 100),
    ];
    let mut failures = Vec::new();
    for &(sql, expected, granules) in cases {
        watch.reset();
        let got = rows(&mut db, sql);
        if got != expected || watch.granules() != granules {
            failures.push(format!(
                "{sql}: rows {got:?}, granules {}; expected {expected:?}, {granules}",
                watch.granules()
            ));
        }
    }
    assert!(failures.is_empty(), "\n  {}", failures.join("\n  "));
}

#[test]
fn key_ranges_hold_in_joins_and_subqueries() {
    let (mut db, watch) = thousand_rows();
    let cases: &[(&str, &[&str], u64)] = &[
        // Both leaves of an inner join take the terms of their own conjuncts.
        (
            "SELECT a.v, b.v FROM t a, t b WHERE a.k = 5 AND b.k = 7",
            &["10|14"],
            2,
        ),
        (
            "SELECT a.v, b.v FROM t a JOIN t b ON b.k = a.k + 2 WHERE a.k = 5 AND b.k < 10",
            &["10|14"],
            2,
        ),
        // A correlated subquery's own constant terms narrow its scan at any register base.
        (
            "SELECT (SELECT count() FROM t i WHERE i.k = 7 AND i.v > o.v) FROM t o WHERE o.k = 5",
            &["1"],
            2,
        ),
        // A value of the outer query does not narrow the inner scan.
        (
            "SELECT (SELECT v FROM t i WHERE i.k = o.k) FROM t o WHERE o.k = 5",
            &["10"],
            101,
        ),
        (
            "SELECT count() FROM t WHERE k IN (SELECT k FROM t WHERE k < 3)",
            &["3"],
            101,
        ),
    ];
    let mut failures = Vec::new();
    for &(sql, expected, granules) in cases {
        watch.reset();
        let got = rows(&mut db, sql);
        if got != expected || watch.granules() != granules {
            failures.push(format!(
                "{sql}: rows {got:?}, granules {}; expected {expected:?}, {granules}",
                watch.granules()
            ));
        }
    }
    // An outer join keeps every row of its preserved side: the rows are what matters.
    assert_eq!(
        rows(
            &mut db,
            "SELECT a.k, b.k FROM t a LEFT JOIN t b ON b.k = a.k + 1000 WHERE a.k = 5"
        ),
        ["5|NULL"]
    );
    assert!(failures.is_empty(), "\n  {}", failures.join("\n  "));
}

#[test]
fn parts_outside_the_ranges_are_left_out() {
    let (mut db, watch) = thousand_rows();
    run(
        &mut db,
        &[&format!(
            "INSERT INTO t SELECT n + 1000, to_string(n + 1000), 2 * (n + 1000) FROM {THOUSAND} c"
        )],
    );
    watch.reset();
    assert_eq!(rows(&mut db, "SELECT v FROM t WHERE k = 1505"), ["3010"]);
    assert_eq!(watch.granules(), 1);
    watch.reset();
    assert_eq!(
        rows(
            &mut db,
            "SELECT count() FROM t WHERE k >= 995 AND k <= 1004"
        ),
        ["10"]
    );
    assert_eq!(
        watch.granules(),
        2,
        "the last granule of the first part and the first of the second"
    );
    watch.reset();
    assert_eq!(rows(&mut db, "SELECT count() FROM t"), ["2000"]);
    assert_eq!(watch.granules(), 200);
}

/** A query, the rows it gives, and the columns each scan reads: `(table, positions)`. */
type ColumnsCase = (&'static str, Vec<&'static str>, Vec<(String, Vec<usize>)>);

#[test]
fn a_scan_reads_only_the_columns_the_statement_names() {
    let (mut db, watch) = open();
    run(
        &mut db,
        &[
            "CREATE TABLE a(k Int64, x String, y Int64) ENGINE = MergeColumns ORDER BY k",
            "CREATE TABLE b(k Int64, x String, y Int64) ENGINE = MergeColumns ORDER BY k",
            "CREATE TABLE c(k Int64, x String, y Int64) ENGINE = MergeColumns ORDER BY k",
            "CREATE TABLE g(k Int64, x Int64, v Int64 ALIAS (x * 2)) ENGINE = MergeColumns ORDER BY k",
            "CREATE TABLE r(x String) ENGINE = MergeColumns",
            "INSERT INTO a VALUES (1, 'a1', 10), (2, 'a2', 20)",
            "INSERT INTO b VALUES (1, 'b1', 100), (3, 'b3', 300)",
            "INSERT INTO c VALUES (1, 'c1', 1000), (2, 'c2', 2000)",
            "INSERT INTO g VALUES (1, 5), (2, 6)",
        ],
    );
    let read = |table: &str, columns: &[usize]| (table.to_string(), columns.to_vec());
    let cases: Vec<ColumnsCase> = vec![
        (
            "SELECT y FROM a WHERE k = 1",
            vec!["10"],
            vec![read("a", &[0, 2])],
        ),
        ("SELECT count() FROM a", vec!["2"], vec![read("a", &[])]),
        (
            "SELECT 1 FROM a WHERE x = 'a2'",
            vec!["1"],
            vec![read("a", &[1])],
        ),
        (
            "SELECT * FROM a WHERE k = 2",
            vec!["2|a2|20"],
            vec![read("a", &[0, 1, 2])],
        ),
        (
            "SELECT a.* FROM a WHERE k = 2",
            vec!["2|a2|20"],
            vec![read("a", &[0, 1, 2])],
        ),
        (
            "SELECT x FROM a ORDER BY y DESC LIMIT 1",
            vec!["a2"],
            vec![read("a", &[1, 2])],
        ),
        (
            "SELECT x, count() FROM a GROUP BY x HAVING max(y) > 15",
            vec!["a2|1"],
            vec![read("a", &[1, 2])],
        ),
        (
            "SELECT a.x, c.y FROM (a JOIN b ON a.k = b.k) JOIN c ON c.k = b.k",
            vec!["a1|1000"],
            vec![read("a", &[0, 1]), read("b", &[0]), read("c", &[0, 2])],
        ),
        (
            "SELECT count() FROM a JOIN b USING (k)",
            vec!["1"],
            vec![read("a", &[0]), read("b", &[0])],
        ),
        (
            "SELECT count() FROM a NATURAL JOIN b",
            vec!["0"],
            vec![read("a", &[0, 1, 2]), read("b", &[0, 1, 2])],
        ),
        (
            "SELECT x FROM a WHERE k IN (SELECT k FROM b)",
            vec!["a1"],
            vec![read("a", &[0, 1]), read("b", &[0])],
        ),
        (
            "SELECT x FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.y = a.y * 10)",
            vec!["a1"],
            vec![read("a", &[1, 2]), read("b", &[2])],
        ),
        // ALIAS v needs only x; ordering by k adds that stored column separately.
        (
            "SELECT v FROM g ORDER BY k",
            vec!["10", "12"],
            vec![read("g", &[0, 1])],
        ),
        (
            "SELECT count() FROM g WHERE v > 10",
            vec!["1"],
            vec![read("g", &[1])],
        ),
        (
            "SELECT x FROM g WHERE k = 2",
            vec!["6"],
            vec![read("g", &[0, 1])],
        ),
        (
            "SELECT k FROM g WHERE k = 2",
            vec!["2"],
            vec![read("g", &[0])],
        ),
    ];
    let mut failures = Vec::new();
    for (sql, expected, columns) in cases {
        watch.reset();
        let got = rows(&mut db, sql);
        if got != expected || watch.columns() != columns {
            failures.push(format!(
                "{sql}: rows {got:?}, read {:?}; expected {expected:?}, {columns:?}",
                watch.columns()
            ));
        }
    }
    // An INSERT's source reads what the SELECT names.
    watch.reset();
    run(&mut db, &["INSERT INTO r SELECT x FROM a WHERE k = 1"]);
    if watch.columns() != [read("a", &[0, 1])] {
        failures.push(format!(
            "INSERT INTO r SELECT x FROM a WHERE k = 1: read {:?}",
            watch.columns()
        ));
    }
    assert_eq!(rows(&mut db, "SELECT x FROM r"), ["a1"]);
    assert!(failures.is_empty(), "\n  {}", failures.join("\n  "));
}

#[test]
fn removed_rows_are_skipped_and_wholly_removed_granules_are_not_read() {
    let (mut db, watch) = thousand_rows();
    // Granules 10 to 29 lose every row, granule 30 two of its ten.
    run(
        &mut db,
        &[
            "DELETE FROM t WHERE k >= 100 AND k < 300",
            "DELETE FROM t WHERE k IN (300, 305)",
        ],
    );
    let cases: &[(&str, &[&str], u64)] = &[
        // Counted from the state record: no granule and no mask is read.
        ("SELECT count() FROM t", &["798"], 100),
        (
            "SELECT count(), sum(k) FROM t WHERE v >= 0",
            &["798|458995"],
            80,
        ),
        // The key selects granules 24 to 34; the first six are wholly removed.
        (
            "SELECT count() FROM t WHERE k BETWEEN 250 AND 349",
            &["48"],
            5,
        ),
        (
            "SELECT k FROM t WHERE k BETWEEN 295 AND 306 ORDER BY k",
            &["301", "302", "303", "304", "306"],
            1,
        ),
        // Granule 9 may end with 100, and keeps its rows.
        (
            "SELECT count() FROM t WHERE k BETWEEN 100 AND 299",
            &["0"],
            1,
        ),
        ("SELECT v FROM t WHERE k = 305", &[], 1),
    ];
    let mut failures = Vec::new();
    for &(sql, expected, granules) in cases {
        watch.reset();
        let got = rows(&mut db, sql);
        if got != expected || watch.granules() != granules {
            failures.push(format!(
                "{sql}: rows {got:?}, granules {}; expected {expected:?}, {granules}",
                watch.granules()
            ));
        }
    }
    assert!(failures.is_empty(), "\n  {}", failures.join("\n  "));
}

/** Mutation IO is counted at the actual granule load, independently of query scan selection. */
#[test]
fn lightweight_deletes_load_only_the_granules_their_key_bounds_can_reach() {
    for (predicate, removed, granules) in [
        ("k BETWEEN 400 AND 405", 6, 2),
        ("k > 400 AND k < 410", 9, 1),
        ("k IN (0, 500, 999)", 3, 4),
        ("k = 400 AND v = -1", 0, 2),
        ("k = 1000", 0, 0),
        ("k = NULL", 0, 0),
        ("k < 0 OR k > 998", 1, 100),
    ] {
        let (mut db, watch) = thousand_rows();
        watch.reset();
        run(&mut db, &[&format!("DELETE FROM t WHERE {predicate}")]);
        assert_eq!(
            watch.mutation_granules.load(Ordering::Relaxed),
            granules,
            "{predicate}"
        );
        assert_eq!(
            rows(&mut db, "SELECT count() FROM t"),
            [(1000 - removed).to_string()],
            "{predicate}"
        );
    }
    let (mut db, watch) = thousand_rows();
    run(
        &mut db,
        &[&format!(
            "INSERT INTO t SELECT n + 2000, to_string(n), 2 * n FROM {THOUSAND} c"
        )],
    );
    watch.reset();
    run(&mut db, &["DELETE FROM t WHERE k > 400 AND k < 410"]);
    assert_eq!(
        watch.mutation_granules.load(Ordering::Relaxed),
        1,
        "the other part is cloned without reading its columns"
    );
    assert_eq!(rows(&mut db, "SELECT count() FROM t"), ["1991"]);
}

#[test]
fn mutation_bounds_keep_composite_key_prefixes_and_full_predicates() {
    for primary in ["", "PRIMARY KEY a"] {
        let (mut db, watch) = open();
        run(
            &mut db,
            &[
                &format!(
                    "CREATE TABLE t(a Int64, b Int64, v Int64) ENGINE = MergeColumns {primary} ORDER BY (a, b) SETTINGS index_step = 10"
                ),
                &format!(
                    "INSERT INTO t SELECT CAST(n / 100 AS Int64), n % 100, n FROM {THOUSAND} c"
                ),
            ],
        );
        watch.reset();
        run(
            &mut db,
            &["DELETE FROM t WHERE a IN (2, 7) AND b >= 40 AND b < 50"],
        );
        let read = watch.mutation_granules.load(Ordering::Relaxed);
        assert_eq!(read, if primary.is_empty() { 4 } else { 22 }, "{primary}");
        assert_eq!(
            rows(&mut db, "SELECT count(), sum(v) FROM t"),
            ["980|489610"],
            "{primary}"
        );
    }
}

#[test]
fn mutation_batches_union_their_ranges_and_keep_later_changed_column_predicates() {
    for (commands, granules) in [
        (
            "UPDATE _row_exists = 0 WHERE k = 3, UPDATE _row_exists = 0 WHERE k = 907",
            2,
        ),
        (
            "UPDATE _row_exists = 0 WHERE k = 3, UPDATE _row_exists = 0 WHERE v = 1814",
            100,
        ),
    ] {
        let (mut db, watch) = thousand_rows();
        watch.reset();
        run(
            &mut db,
            &[&format!(
                "CHANGE TABLE t {commands} SETTINGS wait_for_mutations = 2"
            )],
        );
        assert_eq!(watch.mutation_granules.load(Ordering::Relaxed), granules);
        assert_eq!(
            rows(&mut db, "SELECT count(), sum(k) FROM t"),
            ["998|498590"]
        );
    }
    let (mut db, _) = thousand_rows();
    run(
        &mut db,
        &[
            "CHANGE TABLE t UPDATE v = 0 WHERE k = 3, DELETE WHERE v = 0 SETTINGS wait_for_mutations = 2",
        ],
    );
    assert_eq!(
        rows(&mut db, "SELECT count(), sum(v) FROM t"),
        ["998|998994"]
    );
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM t WHERE k < 5 ORDER BY k"),
        ["1|2", "2|4", "4|8"]
    );
}

/** A new, empty directory for a database on disk, removed by [`Dir`]'s drop. */
struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "coordinator_mergecolumns_scan_{}_{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        Dir(path)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/**
 * A mutation reads only the columns its commands read or assign. Each case damages the values of
 * the other columns, which a read of them cannot miss, so a mutation that read one would fail
 * with `UNFINISHED`.
 */
#[test]
fn a_mutation_reads_only_the_columns_its_commands_name() {
    let delete_by_value = "DELETE FROM t WHERE v = 10";
    let delete_by_key = "DELETE FROM t WHERE k = 7";
    let update = "CHANGE TABLE t UPDATE v = 0 WHERE k = 9 SETTINGS wait_for_mutations = 2";
    let cases = [
        (delete_by_value, &["k", "s"][..]),
        (delete_by_key, &["s", "v"][..]),
        (update, &["s"][..]),
    ];
    for (sql, damaged) in cases {
        let dir = Dir::new();
        let mut db = coordinator_engine::open(&dir.0).expect("open on disk");
        fill_thousand_rows(&mut db);
        drop(db);
        let tables = test_paths::table_directories(&dir.0);
        assert_eq!(tables.len(), 1, "{tables:?}");
        for column in damaged {
            let file = tables[0].join("all_1_1_0").join(&format!("{column}.bin"));
            let mut bytes = file.read().unwrap_or_else(|e| panic!("{file:?}: {e}"));
            *bytes.last_mut().expect("a byte") ^= 0x20;
            file.write(&bytes).expect("write");
        }
        let mut db = coordinator_engine::open(&dir.0).expect("reopen");
        run(&mut db, &[sql]);
        // The damage is there, for a statement that does read the column.
        for column in damaged {
            let query = format!("SELECT {column} FROM t");
            let err = db.query(&query).expect_err(&query);
            assert_eq!(
                err.error_code(),
                ErrorCode::ChecksumDoesntMatch,
                "{sql}: {query}: {err}"
            );
        }
    }
    let (mut db, _) = thousand_rows();
    run(&mut db, &[delete_by_value, delete_by_key, update]);
    assert_eq!(rows(&mut db, "SELECT count() FROM t"), ["998"]);
    assert_eq!(
        rows(
            &mut db,
            "SELECT k, s, v FROM t WHERE k BETWEEN 4 AND 10 ORDER BY k"
        ),
        ["4|4|8", "6|6|12", "8|8|16", "9|9|0", "10|10|20"]
    );
}

// A cheap predicate can reject a full granule before either string stream is opened.
#[test]
fn exact_filters_stage_reads_and_count_only_survivors() {
    let (mut db, watch) = open();
    run(
        &mut db,
        &[
            "CREATE TABLE staged(id UInt64, flag UInt8, label String, payload String) ENGINE = MergeColumns ORDER BY id SETTINGS index_step = 2",
            "INSERT INTO staged VALUES (0,0,'ok','a'),(1,0,'ok','b'),(2,1,'no','c'),(3,1,'ok','d')",
        ],
    );
    for workers in [1, 4] {
        run(
            &mut db,
            &[&format!(
                "SET max_workers = {workers}, merge_min_rows_per_task = 2"
            )],
        );
        watch.reset();
        assert_eq!(
            rows(
                &mut db,
                "SELECT payload FROM staged WHERE label = 'ok' AND flag = 1"
            ),
            ["d"]
        );
        let stages = watch.stages.lock().unwrap().clone();
        for (column, expected) in [(1, 2), (2, 1), (3, 1)] {
            assert_eq!(
                stages.iter().filter(|s| s.contains(&column)).count(),
                expected
            );
        }
        assert_eq!(
            rows(
                &mut db,
                "SELECT count() FROM staged WHERE label = 'ok' AND flag = 1"
            ),
            ["1"]
        );
        assert_eq!(rows(&mut db, "SELECT count() FROM staged"), ["4"]);
    }
}

#[test]
fn exact_filters_preserve_nulls_and_short_circuit_errors() {
    let (mut db, _) = open();
    run(
        &mut db,
        &[
            "CREATE TABLE predicates(k UInt8, n Nullable(UInt8)) ENGINE = MergeColumns ORDER BY k",
            "INSERT INTO predicates VALUES (0,NULL),(1,1)",
        ],
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT k FROM predicates WHERE k != 0 AND 1 % k = 0"
        ),
        ["1"]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT k FROM predicates WHERE k IN (0,1) AND (k = 0 OR n = 1) ORDER BY k"
        ),
        ["0", "1"]
    );
    let error = db
        .query("SELECT k FROM predicates WHERE n = 1 AND 1 % k = 0")
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::IllegalDivision);
}

#[test]
fn parallel_tasks_decode_a_shared_byte_column_block_once() {
    let (mut db, watch) = open();
    run(
        &mut db,
        &[
            "CREATE TABLE bytes(v UInt8) ENGINE = MergeColumns",
            "INSERT INTO bytes SELECT to_uint8(number % 2) FROM numbers(262144)",
        ],
    );
    assert_eq!(
        rows(&mut db, "SELECT sum(v) FROM bytes SETTINGS max_workers = 4"),
        ["131072"]
    );
    let blocks = watch.decoded.lock().unwrap();
    assert_eq!(
        blocks
            .iter()
            .filter(|(path, _)| path.ends_with("/v.bin"))
            .count(),
        1
    );
}

#[test]
fn bounded_sorts_keep_ties_and_only_fetch_winning_payload_granules() {
    let (mut db, watch) = open();
    run(
        &mut db,
        &[
            "CREATE TABLE ranked(k Int64, score Int64, body String) ENGINE = MergeColumns ORDER BY k SETTINGS index_step = 1, max_merge_bytes = 1, max_merge_bytes_when_busy = 1",
            "INSERT INTO ranked VALUES (1,11,'a'), (2,9,'b'), (2,7,'c'), (3,10,'d')",
            "INSERT INTO ranked VALUES (2,8,'e'), (4,13,'f')",
        ],
    );
    for workers in [1, 4] {
        for (order, expected) in [
            ("k ASC", ["b", "c"]),
            ("k DESC", ["d", "b"]),
            ("score DESC", ["a", "d"]),
        ] {
            watch.reset();
            assert_eq!(
                rows(
                    &mut db,
                    &format!(
                        "SELECT body FROM ranked ORDER BY {order} LIMIT 2 OFFSET 1 SETTINGS max_workers = {workers}, merge_min_rows_per_task = 1"
                    )
                ),
                expected
            );
            assert_eq!(
                watch
                    .stages
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|cols| cols.contains(&2))
                    .count(),
                2
            );
        }
    }
    for (direction, first, max_key_granules) in [("ASC", "a", 1), ("DESC", "f", 2)] {
        watch.reset();
        assert_eq!(
            rows(
                &mut db,
                &format!("SELECT body FROM ranked ORDER BY k {direction} LIMIT 1")
            ),
            [first]
        );
        let stages = watch.stages.lock().unwrap();
        assert!(
            (1..=max_key_granules)
                .contains(&stages.iter().filter(|cols| cols.contains(&0)).count())
        );
        assert_eq!(stages.iter().filter(|cols| cols.contains(&2)).count(), 1);
    }
    watch.reset();
    assert_eq!(
        rows(
            &mut db,
            "SELECT body || '!' FROM ranked ORDER BY score DESC LIMIT 1"
        ),
        ["f!"]
    );
    assert_eq!(
        watch
            .stages
            .lock()
            .unwrap()
            .iter()
            .filter(|cols| cols.contains(&2))
            .count(),
        1
    );
    watch.reset();
    assert_eq!(
        rows(
            &mut db,
            "SELECT body FROM ranked WHERE k + 1 > 0 AND score = 11"
        ),
        ["a"]
    );
    assert_eq!(
        watch
            .stages
            .lock()
            .unwrap()
            .iter()
            .filter(|cols| cols.contains(&2))
            .count(),
        1
    );
    run(&mut db, &["DELETE FROM ranked WHERE score = 13"]);
    assert_eq!(
        rows(
            &mut db,
            "SELECT body FROM ranked WHERE score >= 8 ORDER BY k DESC LIMIT 2"
        ),
        ["d", "b"]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT body FROM ranked ORDER BY score + 1 DESC LIMIT 1"
        ),
        ["a"]
    );
    watch.reset();
    assert!(rows(&mut db, "SELECT body FROM ranked ORDER BY k LIMIT 0").is_empty());
    assert!(watch.stages.lock().unwrap().is_empty());
}

#[test]
fn bounded_sort_respects_null_placement_in_both_directions() {
    let (mut db, _) = open();
    run(
        &mut db,
        &[
            "CREATE TABLE placed(id UInt8, score Nullable(Int64)) ENGINE = MergeColumns ORDER BY id",
            "INSERT INTO placed VALUES (0, NULL), (1, 2), (2, 1)",
        ],
    );
    for (order, expected) in [
        ("ASC", ["2", "1"]),
        ("DESC", ["1", "2"]),
        ("DESC NULLS FIRST", ["0", "1"]),
        ("ASC NULLS FIRST", ["0", "2"]),
    ] {
        assert_eq!(
            rows(
                &mut db,
                &format!("SELECT id FROM placed ORDER BY score {order} LIMIT 2")
            ),
            expected
        );
    }
}

#[test]
fn primary_ranges_keep_duplicates_across_index_pages() {
    let (mut db, _) = open();
    run(
        &mut db,
        &[
            "CREATE TABLE page_keys(k UInt64) ENGINE = MergeColumns ORDER BY k SETTINGS index_step = 1",
            "INSERT INTO page_keys SELECT to_uint64(number / 3) FROM numbers(4096)",
        ],
    );
    for workers in [1, 4] {
        let sql = format!(
            "SELECT count() FROM page_keys WHERE k IN (341, 682, 1024) SETTINGS max_workers = {workers}"
        );
        assert_eq!(rows(&mut db, &sql), ["9"]);
    }
}

#[test]
fn minmax_ranked_scan_defers_tiebreak_column_to_second_stage() {
    let (mut db, watch) = open();
    run(
        &mut db,
        &[
            "CREATE TABLE ranked_stage(k UInt64, score Int64, tie Int64, \
             INDEX score_mm score TYPE minmax GRANULARITY 2) \
             ENGINE = MergeColumns ORDER BY k SETTINGS index_step = 2",
            "INSERT INTO ranked_stage VALUES (1, 100, 1), (2, 100, 2), (3, 50, 3), (4, 40, 4)",
        ],
    );
    watch.reset();
    assert_eq!(
        rows(
            &mut db,
            "SELECT score, tie FROM ranked_stage ORDER BY score DESC, tie ASC LIMIT 1 \
             SETTINGS max_workers = 1"
        ),
        ["100|1"]
    );
    let stages = watch.stages.lock().unwrap();
    assert_eq!(stages.iter().filter(|cols| cols.contains(&1)).count(), 2);
    assert_eq!(stages.iter().filter(|cols| cols.contains(&2)).count(), 1);
}

#[test]
fn minmax_ranked_scan_handles_computed_default_leading_column() {
    let (mut db, _) = open();
    run(
        &mut db,
        &[
            "CREATE TABLE default_ranked(k UInt64, payload String) \
             ENGINE = MergeColumns ORDER BY k SETTINGS index_step = 2",
            "INSERT INTO default_ranked VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')",
            "CHANGE TABLE default_ranked ADD COLUMN score Int64 DEFAULT k * 10 \
             SETTINGS wait_for_mutations = 2",
            "CREATE INDEX score_mm ON default_ranked(score) TYPE minmax GRANULARITY 1",
            "CHANGE TABLE default_ranked REALIZE INDEX score_mm SETTINGS wait_for_mutations = 2",
        ],
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT score, payload FROM default_ranked ORDER BY score DESC, payload ASC LIMIT 1 \
             SETTINGS max_workers = 1"
        ),
        ["40|d"]
    );
}
