/*!
 * One query on many cores (Phase 5.3): a scan of a table whose engine splits it
 * (`ColumnStore`, `MemoryStore`) runs on several threads, with the filters and projections
 * over it, and an aggregation or a sort on top. Whatever `max_workers` and
 * `merge_min_rows_per_task` are, a query gives what it gives on one
 * thread: the same rows (unordered groups are compared by key, and a sort breaks ties
 * by the order of one scan), the same error where one thread fails, and a float sum equal up to its last
 * bits.
 *
 * The random test builds tables with many parts and blocks, rows removed from some, and
 * runs random queries at 1, 2, 4, 8, and 13 threads with morsels from one row up; an
 * observer of `ColumnStore` sees the morsels read on the query's own threads, named
 * `query-<n>`. The budget tests run statements under a small `max_query_memory` and see
 * `QUERY_MEMORY_LIMIT_EXCEEDED`, and success at exactly the memory a statement needs.
 *
 * The generator is seeded: a failure names the seed and the query, and repeats.
 */

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use coordinator_engine::{Engine, EngineRegistry};
use coordinator_storage_columnstore::{ColumnStoreEngine, Observer};
use coordinator_storage_memorystore::MemoryStoreEngine;
use coordinator_types::{ErrorCode, Value};

/** A small deterministic generator (SplitMix64). */
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /** A number in `0..n`. */
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    /** One of `items`. */
    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len() as u64) as usize]
    }
}

/** The names of the threads that opened a morsel of a split `ColumnStore` scan. */
#[derive(Default)]
struct Threads(Mutex<BTreeSet<String>>);

impl Observer for Threads {
    fn morsel_opened(&self, _table: &str, _morsel: usize) {
        let name = std::thread::current()
            .name()
            .unwrap_or("unnamed")
            .to_string();
        self.0.lock().unwrap().insert(name);
    }
}

/** An in-memory database whose `ColumnStore` engine reports to `threads`. */
fn open(threads: &Arc<Threads>) -> Box<dyn Engine> {
    let mut registry = EngineRegistry::new();
    registry
        .register(Arc::new(ColumnStoreEngine::with_observer(
            Arc::clone(threads) as Arc<dyn Observer>,
        )))
        .expect("one ColumnStore engine");
    registry
        .register(Arc::new(MemoryStoreEngine::new()))
        .expect("one MemoryStore engine");
    coordinator_engine::open_in_memory_with(Arc::new(registry)).expect("open in memory")
}

fn run(db: &mut Box<dyn Engine>, sql: &str) {
    db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/** The rows of `sql`, or the code and message of the error it fails with. */
fn outcome(db: &mut Box<dyn Engine>, sql: &str) -> Result<Vec<Vec<Value>>, (ErrorCode, String)> {
    db.query(sql)
        .map(|mut r| {
            if sql.contains("GROUP BY") && !sql.contains("ORDER BY") {
                // These generated queries all return the group key in the first column.
                r.rows.sort_by_cached_key(|row| format!("{:?}", row[0]));
            }
            r.rows
        })
        .map_err(|e| (e.error_code(), e.message().to_string()))
}

/** A random condition on the columns of the test tables, each written `{a}column`. */
fn predicate(r: &mut Random, depth: u32) -> String {
    let leaf = match r.below(8) {
        0 => format!("{{a}}k > {}", r.below(100) as i64 - 50),
        1 => format!(
            "{{a}}k BETWEEN {} AND {}",
            r.below(60) as i64 - 50,
            r.below(60) as i64 - 10
        ),
        2 => format!("{{a}}g = {}", r.below(6)),
        3 => format!("{{a}}g IN ({}, {})", r.below(6), r.below(6)),
        4 => format!("{{a}}s < '{}'", r.pick(&["a", "b", "bb", "c"])),
        5 => format!("{{a}}s LIKE '{}%'", r.pick(&["a", "b", "c"])),
        6 => format!("{{a}}f < {}", r.below(200) as i64 - 100),
        _ => "1 = 1".to_string(),
    };
    if depth == 0 || r.below(3) == 0 {
        return leaf;
    }
    let other = predicate(r, depth - 1);
    match r.below(3) {
        0 => format!("({leaf} AND {other})"),
        1 => format!("({leaf} OR {other})"),
        _ => format!("NOT ({leaf} AND {other})"),
    }
}

/** A random query of `{t}` (and of `{u}`, the other table of the same engine). */
fn query(r: &mut Random) -> (String, bool) {
    let full = predicate(r, 2);
    let p = full.replace("{a}", "");
    let n = 1 + r.below(30);
    let exact = |sql: String| (sql, false);
    match r.below(17) {
        0 => exact(format!("SELECT k, g, s FROM {{t}} WHERE {p}")),
        1 => exact(format!("SELECT k, s FROM {{t}} WHERE {p} LIMIT {n}")),
        2 => exact(format!(
            "SELECT k + g AS x, upper(s) FROM {{t}} WHERE {p} LIMIT {n} OFFSET {}",
            r.below(20)
        )),
        3 => exact(format!(
            "SELECT g, count(), sum(k), min(k), max(s), avg(k), count() FILTER (WHERE k > 0) FROM {{t}} WHERE {p} GROUP BY g"
        )),
        4 => (
            format!("SELECT g, sum(f), avg(f), count() FROM {{t}} WHERE {p} GROUP BY g"),
            true,
        ),
        5 => exact(format!("SELECT k, g, s FROM {{t}} WHERE {p} ORDER BY s, g")),
        6 => exact(format!(
            "SELECT k, g, s FROM {{t}} WHERE {p} ORDER BY g DESC, k LIMIT {n}"
        )),
        7 => exact(format!("SELECT DISTINCT g, s FROM {{t}} WHERE {p}")),
        8 => exact(format!("SELECT count() FROM {{t}} WHERE {p}")),
        9 => exact("SELECT count(), min(k), max(k) FROM {t}".to_string()),
        10 => exact(format!(
            "SELECT x.k, y.s FROM {{t}} AS x JOIN {{u}} AS y ON x.k = y.k WHERE {}",
            full.replace("{a}", "x.")
        )),
        // Order-dependent aggregates fold on one thread, over the threads' rows in order.
        11 => exact(format!(
            "SELECT g, group_concat(s), group_concat(k, '-') FROM {{t}} WHERE {p} GROUP BY g"
        )),
        12 => exact(format!(
            "SELECT k % 5 AS m, count() FROM {{t}} WHERE {p} GROUP BY m HAVING count() > 1 ORDER BY m"
        )),
        13 => exact(format!(
            "WITH c AS (SELECT g, sum(k) AS total FROM {{t}} WHERE {p} GROUP BY g) SELECT * FROM c WHERE total > 0"
        )),
        14 => exact(format!(
            "SELECT k, s FROM {{t}} WHERE g IN (SELECT g FROM {{u}} WHERE {p})"
        )),
        15 => exact(format!(
            "SELECT k, row_number() OVER (PARTITION BY g ORDER BY k) FROM {{t}} WHERE {p}"
        )),
        // Rows whose `k` is the literal fail; a `LIMIT` may stop before them.
        _ => exact(format!(
            "SELECT k, 100 % (k - {}) FROM {{t}} WHERE {p} LIMIT {}",
            r.below(100) as i64 - 50,
            1 + r.below(400)
        )),
    }
}

/** Whether the float cells of `got` equal those of `want` up to their last bits. */
fn close(got: &[Vec<Value>], want: &[Vec<Value>]) -> bool {
    got.len() == want.len()
        && got.iter().zip(want).all(|(a, b)| {
            a.len() == b.len()
                && a.iter().zip(b).all(|(x, y)| match (x, y) {
                    (Value::Float64(x), Value::Float64(y)) => {
                        (x - y).abs() <= 1e-9 * x.abs().max(y.abs()).max(1.0)
                    }
                    _ => x == y,
                })
        })
}

/** One round of the random test with `seed`: how many of its queries ran, and of how many. */
fn round(seed: u64, threads: &Arc<Threads>) -> (usize, usize) {
    let mut r = Random(seed);
    let mut db = open(threads);
    let granularity = 1 + r.below(8);
    for t in ["m", "n"] {
        // No background merge fits these limits, so the table keeps a part for each insert; it
        // does not stop merges, which would stop the mutations below and hang their wait.
        run(
            &mut db,
            &format!(
                "CREATE TABLE {t}(k Int64, g Int64, s String, f Float64) ENGINE = ColumnStore ORDER BY k \
             SETTINGS index_step = {granularity}, max_merge_bytes = 1, \
             max_merge_bytes_when_busy = 1"
            ),
        );
    }
    for t in ["y", "z"] {
        run(
            &mut db,
            &format!(
                "CREATE TABLE {t}(k Int64, g Int64, s String, f Float64) ENGINE = MemoryStore"
            ),
        );
    }
    for _ in 0..6 + r.below(6) {
        let rows: Vec<String> = (0..1 + r.below(60))
            .map(|_| {
                let s: String = (0..r.below(3)).map(|_| *r.pick(&['a', 'b', 'c'])).collect();
                format!(
                    "({}, {}, '{s}', {} / 7.0)",
                    r.below(100) as i64 - 50,
                    r.below(6),
                    r.below(2000) as i64 - 1000
                )
            })
            .collect();
        let values = rows.join(", ");
        let (mc, mem) = *r.pick(&[("m", "y"), ("n", "z"), ("m", "y")]);
        run(&mut db, &format!("INSERT INTO {mc} VALUES {values}"));
        run(&mut db, &format!("INSERT INTO {mem} VALUES {values}"));
        if r.below(4) == 0 {
            let (in_mc, in_mem) = match r.below(2) {
                0 => {
                    let divisor = 3 + r.below(5);
                    (
                        format!("DELETE FROM {mc} WHERE k % {divisor} = 0"),
                        format!("ALTER TABLE {mem} DELETE WHERE k % {divisor} = 0"),
                    )
                }
                _ => {
                    let g = r.below(6);
                    (
                        format!(
                            "ALTER TABLE {mc} UPDATE s = 'u' WHERE g = {g} SETTINGS wait_for_mutations = 2"
                        ),
                        format!("ALTER TABLE {mem} UPDATE s = 'u' WHERE g = {g}"),
                    )
                }
            };
            run(&mut db, &in_mc);
            run(&mut db, &in_mem);
        }
    }
    let (mut ran, mut queries) = (0, 0);
    for _ in 0..30 {
        let (template, floats) = query(&mut r);
        for (t, u) in [("m", "n"), ("y", "z")] {
            let sql = template.replace("{t}", t).replace("{u}", u);
            let want = outcome(&mut db, &format!("{sql} SETTINGS max_workers = 1"));
            queries += 1;
            ran += usize::from(want.is_ok());
            for max_workers in [2, 4, 8, 13] {
                let morsel = *r.pick(&[1, 2, 7, 64, 163_840]);
                // The settings come by `SET` for some statements and by `SETTINGS` for others.
                let got = if r.below(2) == 0 {
                    run(
                        &mut db,
                        &format!(
                            "SET max_workers = {max_workers}, merge_min_rows_per_task = {morsel}"
                        ),
                    );
                    let got = outcome(&mut db, &sql);
                    run(
                        &mut db,
                        "SET max_workers = 0, merge_min_rows_per_task = 163840",
                    );
                    got
                } else {
                    outcome(
                        &mut db,
                        &format!(
                            "{sql} SETTINGS max_workers = {max_workers}, merge_min_rows_per_task = {morsel}"
                        ),
                    )
                };
                let same = match (&got, &want) {
                    (Ok(got), Ok(want)) if floats => close(got, want),
                    _ => got == want,
                };
                assert!(
                    same,
                    "seed {seed}, {max_workers} threads, morsels of {morsel} rows: {sql}\n  got:  {got:?}\n  want: {want:?}"
                );
            }
        }
    }
    (ran, queries)
}

#[test]
fn many_threads_answer_as_one_does() {
    let threads = Arc::new(Threads::default());
    let (mut ran, mut queries) = (0, 0);
    for seed in 0..40 {
        let (r, q) = round(seed, &threads);
        ran += r;
        queries += q;
    }
    // Only the queries that divide by zero on purpose may fail.
    assert!(ran * 100 >= queries * 90, "{ran} of {queries} queries ran");
    let seen = threads.0.lock().unwrap();
    let query_threads = seen
        .iter()
        .filter(|name| name.starts_with("query-"))
        .count();
    assert!(
        query_threads >= 4,
        "the morsels were read on the query's threads: {seen:?}"
    );
}

/** A database with a `ColumnStore` table `m`, a `MemoryStore` table `y`, and an unsorted columnar table `b` of `rows` rows. */
fn budget_db(rows: u64) -> Box<dyn Engine> {
    let mut db = open(&Arc::new(Threads::default()));
    run(
        &mut db,
        "CREATE TABLE m(k Int64, s String) ENGINE = ColumnStore ORDER BY k SETTINGS index_step = 64",
    );
    run(&mut db, "SYSTEM STOP MERGES m");
    run(
        &mut db,
        "CREATE TABLE y(k Int64, s String) ENGINE = MemoryStore",
    );
    run(&mut db, "CREATE TABLE b(k Int64, s String)");
    for part in 0..4 {
        let values: Vec<String> = (0..rows / 4)
            .map(|i| format!("({}, 'row {i}')", part * rows + i))
            .collect();
        for t in ["m", "y", "b"] {
            run(
                &mut db,
                &format!("INSERT INTO {t} VALUES {}", values.join(", ")),
            );
        }
    }
    db
}

/** Assert `sql` fails with `QUERY_MEMORY_LIMIT_EXCEEDED` under a limit of `limit` bytes. */
fn exceeds(db: &mut Box<dyn Engine>, sql: &str, limit: u64) {
    let err = db.query(sql).map(|_| ()).expect_err(sql);
    assert_eq!(
        err.error_code(),
        ErrorCode::QueryMemoryLimitExceeded,
        "{sql}: {err}"
    );
    assert!(
        err.message()
            .starts_with("memory limit (for query) exceeded: would use "),
        "{sql}: {err}"
    );
    assert!(
        err.message()
            .ends_with(&format!(", maximum: {limit} bytes")),
        "{sql}: {err}"
    );
}

#[test]
fn a_query_past_its_memory_limit_fails_on_any_number_of_threads() {
    let mut db = budget_db(4000);
    let limit = 20_000;
    for threads in [1, 4] {
        let settings = format!(
            "SETTINGS max_workers = {threads}, max_query_memory = {limit}, merge_min_rows_per_task = 100"
        );
        for t in ["m", "y", "b"] {
            // A group per row, every row sorted, a hash table of every row, every distinct row.
            exceeds(
                &mut db,
                &format!("SELECT k, count() FROM {t} GROUP BY k {settings}"),
                limit,
            );
            exceeds(
                &mut db,
                &format!("SELECT k, s FROM {t} ORDER BY s {settings}"),
                limit,
            );
            exceeds(
                &mut db,
                &format!("SELECT x.k FROM {t} AS x JOIN {t} AS y ON x.s = y.s {settings}"),
                limit,
            );
            exceeds(
                &mut db,
                &format!("SELECT DISTINCT s FROM {t} {settings}"),
                limit,
            );
            exceeds(
                &mut db,
                &format!("SELECT uniqExact(s) FROM {t} {settings}"),
                limit,
            );
        }
    }
    // The limit was the statement's: the next statement runs without it.
    let rows = outcome(&mut db, "SELECT k, count() FROM m GROUP BY k").expect("no limit");
    assert_eq!(rows.len(), 4000);
}

#[test]
fn a_query_runs_at_exactly_the_memory_it_needs() {
    let mut db = budget_db(400);
    for sql in [
        "SELECT k, s FROM b ORDER BY s",
        "SELECT s, count() FROM b GROUP BY s",
        "SELECT k, s FROM m ORDER BY s SETTINGS max_workers = 1",
    ] {
        let limited = |limit: u64| {
            format!(
                "{sql}{} max_query_memory = {limit}",
                if sql.contains("SETTINGS") {
                    ","
                } else {
                    " SETTINGS"
                }
            )
        };
        let fits = |db: &mut Box<dyn Engine>, limit: u64| db.query(&limited(limit)).is_ok();
        // The least limit it runs under: it runs under `high` and not under `low`.
        let (mut low, mut high) = (1, 1 << 30);
        assert!(fits(&mut db, high) && !fits(&mut db, low), "{sql}");
        while high - low > 1 {
            let mid = (low + high) / 2;
            if fits(&mut db, mid) {
                high = mid;
            } else {
                low = mid;
            }
        }
        exceeds(&mut db, &limited(high - 1), high - 1);
        let rows = outcome(&mut db, &limited(high)).expect("runs at the limit it needs");
        assert_eq!(
            rows,
            outcome(&mut db, sql).expect("runs without a limit"),
            "{sql}"
        );
    }
}

#[test]
fn set_limits_the_session_and_a_failed_set_changes_nothing() {
    let mut db = budget_db(400);
    let sql = "SELECT k, s FROM y ORDER BY s";
    let err = db
        .execute("SET max_query_memory = 1000, max_threadz = 2")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::UnknownSetting);
    assert_eq!(err.message(), "unknown setting max_threadz");
    assert!(db.query(sql).is_ok(), "the failed SET set no limit");

    run(&mut db, "SET max_query_memory = 1000");
    exceeds(&mut db, sql, 1000);
    exceeds(&mut db, "SELECT DISTINCT s FROM b", 1000);
    // A statement's own settings take over the session's while it runs.
    assert!(
        db.query(&format!("{sql} SETTINGS max_query_memory = 0"))
            .is_ok()
    );
    exceeds(&mut db, sql, 1000);
    run(&mut db, "SET max_query_memory = 0");
    assert!(db.query(sql).is_ok());
}

#[test]
fn an_error_is_the_one_a_single_thread_meets_first() {
    let mut db = budget_db(4000);
    // The last 300 rows of each part fail; one thread fails at the first of them, `k = 700`.
    let sql = "SELECT k, CAST(if(k % 4000 < 700, '1', s) AS Int64) FROM {t}";
    for t in ["m", "y"] {
        let sql = sql.replace("{t}", t);
        let want = outcome(&mut db, &format!("{sql} SETTINGS max_workers = 1")).expect_err("fails");
        assert_eq!(want.0, ErrorCode::CannotParseText);
        for threads in [2, 4, 8] {
            let got = outcome(
                &mut db,
                &format!("{sql} SETTINGS max_workers = {threads}, merge_min_rows_per_task = 50"),
            );
            assert_eq!(got, Err(want.clone()), "{threads} threads: {sql}");
        }
        // A `LIMIT` that stops before the first failing row never sees an error.
        let rows = outcome(
            &mut db,
            &format!("{sql} LIMIT 700 SETTINGS max_workers = 8, merge_min_rows_per_task = 50"),
        )
        .expect("the failing rows are past the limit");
        assert_eq!(rows.len(), 700);
    }
}

#[test]
fn distinct_and_window_match_one_thread_across_morsels() {
    let mut db = open(&Arc::new(Threads::default()));
    run(
        &mut db,
        "CREATE TABLE m(k Int64, g Int64, s String) ENGINE = ColumnStore ORDER BY k \
         SETTINGS index_step = 1, max_merge_bytes = 1, max_merge_bytes_when_busy = 1",
    );
    run(
        &mut db,
        "CREATE TABLE y(k Int64, g Int64, s String) ENGINE = MemoryStore",
    );
    for index in 0..48 {
        let k = index % 12;
        let g = index % 3;
        let s = if index % 4 == 0 { "same" } else { "other" };
        for table in ["m", "y"] {
            run(
                &mut db,
                &format!("INSERT INTO {table} VALUES ({k}, {g}, '{s}')"),
            );
        }
    }
    for table in ["m", "y"] {
        for query in [
            "SELECT DISTINCT g, s FROM {table}",
            "SELECT DISTINCT k, g, s FROM {table} LIMIT 17",
            "SELECT k, g, row_number() OVER (PARTITION BY g ORDER BY k), \
             sum(k) OVER (PARTITION BY g ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), \
             lag(s, 1, 'none') OVER (PARTITION BY g ORDER BY k) FROM {table}",
            "SELECT k, ntile(3) OVER (PARTITION BY g ORDER BY k), \
             nth_value(s, 2) OVER (PARTITION BY g ORDER BY k) FROM {table}",
            "SELECT sum(100 % (k - k)) OVER (PARTITION BY g ORDER BY k), \
             ntile(0) OVER (PARTITION BY g ORDER BY k) FROM {table}",
        ] {
            let sql = query.replace("{table}", table);
            let want = outcome(&mut db, &format!("{sql} SETTINGS max_workers = 1"));
            for workers in [2, 4, 8, u64::MAX] {
                let got = outcome(
                    &mut db,
                    &format!("{sql} SETTINGS max_workers = {workers}, merge_min_rows_per_task = 1"),
                );
                assert_eq!(got, want, "{workers} workers on {table}: {sql}");
            }
        }
    }
}

#[test]
fn distinct_and_prepared_scalar_match_one_thread() {
    let mut db = open(&Arc::new(Threads::default()));
    run(
        &mut db,
        "CREATE TABLE d(u UInt64 NULL, f Float64 NULL, s String NULL, g UInt64) ENGINE = MemoryStore",
    );
    run(
        &mut db,
        "INSERT INTO d VALUES
         (1, 0.0, 'a', 1), (1, -0.0, 'a', 1), (2, sqrt(-1), 'b', 1),
         (NULL, NULL, NULL, 2), (3, 1.5, 'c', 2), (3, 2.5, 'c', 2)",
    );
    for sql in [
        "SELECT count(DISTINCT u), count(DISTINCT f), count(DISTINCT s) FROM d",
        "SELECT g, count(DISTINCT u), count(DISTINCT s) FROM d GROUP BY g ORDER BY g",
        "SELECT g, sum(CASE WHEN u >= 2 THEN u ELSE 0 END), \
         sum(CASE WHEN u < 2 THEN 1 ELSE 0 END) FROM d GROUP BY g ORDER BY g",
        "SELECT g, sumIf(u, u >= 2), countIf(u < 2) FROM d GROUP BY g ORDER BY g",
        "SELECT g, sumIf(100 % (u - u), u = 1) FROM d GROUP BY g ORDER BY g",
        "SELECT count(), avg(f) FROM d WHERE f > (SELECT avg(u) FROM d)",
        "SELECT s, count(), avg(f) FROM d GROUP BY s ORDER BY s",
        "SELECT s, sum(u), sum(f) FROM d GROUP BY s ORDER BY s",
        "SELECT u, f FROM d ORDER BY f DESC, u ASC LIMIT 3",
        "SELECT s, g, count() FROM d GROUP BY s, g ORDER BY s, g LIMIT 2",
        "SELECT CASE WHEN u = 1 THEN 1 ELSE 10 % (u - u) END FROM d WHERE u = 1",
    ] {
        let want = outcome(&mut db, &format!("{sql} SETTINGS max_workers = 1"));
        for workers in [2, 4, 8] {
            let got = outcome(
                &mut db,
                &format!("{sql} SETTINGS max_workers = {workers}, merge_min_rows_per_task = 1"),
            );
            assert_eq!(got, want, "{workers} workers: {sql}");
        }
    }
}

/**
 * Top-N over dense numeric keys and the ordered single-part scan agree with one thread:
 * mixed sort directions, `OFFSET`, a retain larger than the table, and a second part
 * arriving later all return the same rows in the same order at any worker count.
 */
#[test]
fn top_n_and_ordered_limit_match_one_thread() {
    let mut db = open(&Arc::new(Threads::default()));
    run(
        &mut db,
        "CREATE TABLE s(k UInt64, v Float64, t String) ENGINE = ColumnStore ORDER BY k \
         SETTINGS max_merge_bytes = 1, max_merge_bytes_when_busy = 1",
    );
    let values = |from: u64, upto: u64| {
        (from..upto)
            .map(|i| {
                let v = (i.wrapping_mul(7_919).wrapping_add(13) % 1_000_000) as f64 / 1000.0;
                format!("({}, {}, 's{}')", i + 1, v, i % 7)
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    run(
        &mut db,
        &format!("INSERT INTO s VALUES {}", values(0, 20_000)),
    );
    for sql in [
        "SELECT k, v FROM s ORDER BY v DESC, k ASC LIMIT 20",
        "SELECT k, v FROM s ORDER BY v DESC, k ASC LIMIT 100 OFFSET 10000",
        "SELECT k, v FROM s ORDER BY v ASC, k DESC LIMIT 50 OFFSET 500",
        "SELECT k, v, t FROM s ORDER BY k LIMIT 1000",
        "SELECT k, v, t FROM s ORDER BY k LIMIT 100000",
        "SELECT k, v, t FROM s ORDER BY k DESC LIMIT 25",
        "SELECT k, v FROM s WHERE v > 900 ORDER BY k LIMIT 1000",
        "SELECT k, v FROM s WHERE v > 900 ORDER BY v DESC, k ASC LIMIT 30",
        "SELECT k, v FROM s ORDER BY t, v DESC, k ASC LIMIT 40",
    ] {
        let want = outcome(&mut db, &format!("{sql} SETTINGS max_workers = 1"));
        assert!(want.is_ok(), "{sql}: {want:?}");
        for workers in [2, 4, 8, u64::MAX] {
            let got = outcome(
                &mut db,
                &format!("{sql} SETTINGS max_workers = {workers}, merge_min_rows_per_task = 64"),
            );
            assert_eq!(got, want, "{workers} workers: {sql}");
        }
    }
    // A second part makes the scan unordered: the conservative answer must still be correct.
    run(
        &mut db,
        &format!("INSERT INTO s VALUES {}", values(20_000, 25_000)),
    );
    for sql in [
        "SELECT k, v FROM s ORDER BY v DESC, k ASC LIMIT 20",
        "SELECT k, v, t FROM s ORDER BY k LIMIT 1000",
        "SELECT k, v FROM s ORDER BY v DESC, k ASC LIMIT 100 OFFSET 10000",
    ] {
        let want = outcome(&mut db, &format!("{sql} SETTINGS max_workers = 1"));
        for workers in [2, 4, 8, u64::MAX] {
            let got = outcome(
                &mut db,
                &format!("{sql} SETTINGS max_workers = {workers}, merge_min_rows_per_task = 64"),
            );
            assert_eq!(got, want, "{workers} workers on two parts: {sql}");
        }
    }
}

/**
 * A UNION ALL whose branches fill the whole worker pool with morsels must not deadlock
 * the string aggregation waiting for cooperative tasks on the statement thread.
 */
#[test]
fn union_all_group_by_completes_with_morsels_beyond_the_worker_pool() {
    let mut db = open(&Arc::new(Threads::default()));
    run(
        &mut db,
        "CREATE TABLE e(k UInt64, v Float64) ENGINE = ColumnStore ORDER BY k",
    );
    let values: Vec<String> = (0..20_000u64)
        .map(|i| {
            let v = (i.wrapping_mul(7_919).wrapping_add(13) % 1_000_000) as f64 / 1000.0;
            format!("({}, {})", i + 1, v)
        })
        .collect();
    run(
        &mut db,
        &format!("INSERT INTO e VALUES {}", values.join(", ")),
    );
    let sql = "SELECT bucket, count() AS c, sum(v) AS total FROM (\
         SELECT 'low' AS bucket, v FROM e WHERE v < 100 UNION ALL \
         SELECT 'high' AS bucket, v FROM e WHERE v >= 900) AS buckets \
         GROUP BY bucket ORDER BY bucket";
    let want = outcome(&mut db, &format!("{sql} SETTINGS max_workers = 1"))
        .expect("one worker answers the union");
    for workers in [2, 4, 8, u64::MAX] {
        let got = outcome(
            &mut db,
            &format!("{sql} SETTINGS max_workers = {workers}, merge_min_rows_per_task = 1"),
        )
        .unwrap_or_else(|error| panic!("{workers} workers deadlocked or failed: {error:?}"));
        assert!(close(&got, &want), "{workers} workers: {got:?} != {want:?}");
    }
}

/** A key can continue across storage blocks and can recur in overlapping parts. */
#[test]
fn ordered_groups_match_independent_counts_across_blocks_and_parts() {
    let mut db = open(&Arc::new(Threads::default()));
    run(
        &mut db,
        "CREATE TABLE ordered_runs(k UInt64, part UInt8, v Int64) ENGINE = ColumnStore ORDER BY (k, part) SETTINGS index_step = 1024, max_merge_bytes = 1, max_merge_bytes_when_busy = 1",
    );
    let sql = "SELECT k, count(), sum(v), min(v), max(v) FROM ordered_runs GROUP BY k HAVING count() >= 12001 ORDER BY k";
    for copies in 1..=2u64 {
        run(
            &mut db,
            "INSERT INTO ordered_runs SELECT to_uint64(number / 12001), number % 2, number % 5 FROM numbers(36003)",
        );
        let expected = (0..3)
            .map(|k| {
                let sum: u64 = (k * 12001..(k + 1) * 12001).map(|i| i % 5).sum();
                vec![
                    Value::UInt64(k),
                    Value::UInt64(copies * 12001),
                    Value::Int64((sum * copies) as i64),
                    Value::Int64(0),
                    Value::Int64(4),
                ]
            })
            .collect::<Vec<_>>();
        for workers in [1, 4] {
            let query =
                format!("{sql} SETTINGS max_workers = {workers}, merge_min_rows_per_task = 1024");
            assert_eq!(outcome(&mut db, &query).unwrap(), expected);
        }
    }
}
