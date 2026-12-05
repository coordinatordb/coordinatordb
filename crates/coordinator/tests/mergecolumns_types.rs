/*!
 * `MergeColumns` stores every column type (Phase 2.2, composite types): each composite
 * column is split into its streams, one file each, and reads back the same through
 * granules, key ranges, merges, and a reopen. The reference is the same rows in a
 * `Memory` table, which holds encoded columns.
 */

mod test_paths;

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use coordinator_engine::Engine;
use coordinator_types::Value;

/** Run each statement of `sql`. */
fn run(db: &mut Box<dyn Engine>, sql: &[&str]) {
    for statement in sql {
        db.execute(statement)
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
}

/** The rows of `sql`. */
fn values(db: &mut Box<dyn Engine>, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}")).rows
}

/** A new, empty directory for a database on disk, removed by [`Dir`]'s drop. */
struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "coordinator_mergecolumns_types_{}_{n}",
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

/** The columns of the tables of [`composite_columns_read_back_through_granules_merges_and_reopens`]. */
const COLUMNS: &str = "k Int64, a Array(Nullable(String)), t Tuple(x Int8, y Map(String, Array(UInt8))), \
    v Variant(String, UInt64), d Dynamic(max_types = 1), j JSON(max_dynamic_paths = 1, p Int64), g Geometry, \
    q QBit(Float32, 3), l Array(LowCardinality(String)), e Tuple(), n Nested(x Int64, y String)";

/**
 * The row of key `k` as SQL literals: every part of every composite type takes values
 * and NULLs or empties as `k` varies, and `Dynamic` and `JSON` meet more types and paths
 * than they keep apart, so granules differ in what they share.
 */
fn row(k: i64) -> String {
    let a = match k % 3 {
        0 => "[]".to_string(),
        1 => format!("['s{k}', NULL]"),
        _ => format!("[NULL, '', 'x{k}']"),
    };
    let t = if k % 2 == 0 {
        format!("({}, map('m', [{}, 1]))", k % 100, k % 256)
    } else {
        format!("({}, map())", -(k % 100))
    };
    let v = match k % 3 {
        0 => format!("'v{k}'"),
        1 => format!("{k}"),
        _ => "NULL".to_string(),
    };
    let d = match k % 4 {
        0 => format!("{k}"),
        1 => format!("'d{k}'"),
        2 => format!("[{k}, 1]"),
        _ => "NULL".to_string(),
    };
    let j = match k % 3 {
        0 => format!("'{{\"p\": {k}, \"a{}\": {k}}}'", k % 5),
        1 => format!("'{{\"b\": \"s{k}\", \"c\": [1, {k}]}}'"),
        _ => "'{}'".to_string(),
    };
    let g = match k % 3 {
        0 => format!("({k}, 0.5)::Point"),
        1 => format!("[(0, 0), ({k}, 1)]::Ring"),
        _ => "NULL".to_string(),
    };
    let q = format!("[{k}, -0.5, {}]", k * 1000);
    let l = if k % 2 == 0 {
        format!("['l{}', 'm', 'l{}']", k % 3, k % 3)
    } else {
        "[]".to_string()
    };
    let n = if k % 2 == 0 {
        format!("[{k}, 1], ['n{k}', '']")
    } else {
        "[], []".to_string()
    };
    format!("({k}, {a}, {t}, {v}, {d}, {j}, {g}, {q}, {l}, (), {n})")
}

/** An `INSERT` into `table` of the rows of `keys`. */
fn insert(table: &str, keys: impl Iterator<Item = i64>) -> String {
    let rows: Vec<String> = keys.map(row).collect();
    format!("INSERT INTO {table} VALUES {}", rows.join(", "))
}

/** Assert that `sql`, run on the table `m` and on the reference `b`, gives the same rows. */
fn same(db: &mut Box<dyn Engine>, sql: &str) {
    let got = values(db, &sql.replace("{t}", "m"));
    let want = values(db, &sql.replace("{t}", "b"));
    assert!(!want.is_empty(), "{sql}: the reference has no rows");
    assert_eq!(got, want, "{sql}");
}

#[test]
fn composite_columns_read_back_through_granules_merges_and_reopens() {
    let dir = Dir::new();
    let mut db = coordinator_engine::open(&dir.0).expect("open on disk");
    run(
        &mut db,
        &[
            &format!(
                "CREATE TABLE m({COLUMNS}) ENGINE = MergeColumns ORDER BY k \
             SETTINGS index_step = 3"
            ),
            &format!("CREATE TABLE b({COLUMNS})"),
        ],
    );
    // Three parts whose keys interleave.
    for keys in [(0..40).step_by(3), (1..40).step_by(3), (2..40).step_by(3)] {
        let keys: Vec<i64> = keys.collect();
        run(
            &mut db,
            &[
                &insert("m", keys.iter().copied()),
                &insert("b", keys.iter().copied()),
            ],
        );
    }
    let queries = [
        "SELECT * FROM {t} ORDER BY k",
        "SELECT k, a, t.y, v, d, j, g, q, l, e, n.x, n.y, n FROM {t} WHERE k BETWEEN 7 AND 23 ORDER BY k",
        "SELECT k, j.p, j.b, d FROM {t} WHERE k > 30 ORDER BY k",
        "SELECT count(), sum(length(a)), sum(length(l)) FROM {t}",
    ];
    for sql in queries {
        same(&mut db, sql);
    }
    run(&mut db, &["OPTIMIZE TABLE m FINAL"]);
    assert_eq!(
        values(
            &mut db,
            "SELECT count() FROM system.data_parts WHERE is_active AND table_name = 'm'"
        ),
        [[Value::UInt64(1)]]
    );
    for sql in queries {
        same(&mut db, sql);
    }
    drop(db);
    let mut db = coordinator_engine::open(&dir.0).expect("reopen");
    for sql in queries {
        same(&mut db, sql);
    }
}

/** The files of the one part of table `t` of the database in `dir`, sorted. */
fn part_files(dir: &Dir) -> Vec<String> {
    let tables: Vec<PathBuf> = test_paths::table_directories(&dir.0);
    assert_eq!(tables.len(), 1, "{tables:?}");
    let parts: Vec<PathBuf> = std::fs::read_dir(&tables[0])
        .expect("table")
        .map(|e| e.expect("entry").path())
        .collect();
    assert_eq!(parts.len(), 1, "{parts:?}");
    let mut files: Vec<String> = std::fs::read_dir(&parts[0])
        .expect("part")
        .map(|e| e.expect("file").file_name().to_string_lossy().into_owned())
        .collect();
    files.sort();
    files
}

#[test]
fn each_stream_of_a_column_is_a_file_of_the_part() {
    let dir = Dir::new();
    let mut db = coordinator_engine::open(&dir.0).expect("open on disk");
    run(
        &mut db,
        &[
            "CREATE TABLE t(k Int64, a Array(Nullable(String)), p Tuple(Int8, Map(String, UInt8)), v Variant(String, UInt8), \
         e Tuple(), q QBit(BFloat16, 2), s SimpleAggregateFunction(max, Nullable(UInt8))) ENGINE = MergeColumns ORDER BY k",
            "INSERT INTO t VALUES (1, ['a', NULL], (1, map('k', 2)), 'x', (), [1, 2], NULL), (2, [], (2, map()), 3, (), [0, 0], 5)",
        ],
    );
    let mut want = vec!["meta", "primary.idx", "k.bin", "k.mrk"];
    want.extend(["a.size0.bin", "a.null.bin", "a.bin", "a.mrk"]);
    want.extend([
        "p.1.bin",
        "p.2.size0.bin",
        "p.2.keys.bin",
        "p.2.values.bin",
        "p.mrk",
    ]);
    want.extend([
        "v.variant_discr.bin",
        "v.variant0.bin",
        "v.variant1.bin",
        "v.mrk",
    ]);
    want.extend(["e.bin", "e.mrk"]);
    // A plane per bit of a 16-bit element.
    let planes: Vec<String> = (1..=16).map(|j| format!("q.{j}.bin")).collect();
    want.extend(planes.iter().map(String::as_str));
    want.extend(["q.mrk", "s.null.bin", "s.bin", "s.mrk"]);
    want.sort();
    assert_eq!(part_files(&dir), want);
    assert_eq!(
        values(&mut db, "SELECT k, a, p, v, e, q, s FROM t ORDER BY k").len(),
        2,
        "the part reads back"
    );
}

#[test]
fn aggregate_function_states_are_stored_whole() {
    let mut db = coordinator_engine::open_in_memory().expect("open in memory");
    run(
        &mut db,
        &[
            "CREATE TABLE src(n UInt64)",
            "INSERT INTO src VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)",
            "CREATE TABLE a(k UInt64, s AggregateFunction(sum, UInt64), m AggregateFunction(max, String)) \
         ENGINE = MergeColumns ORDER BY k",
            "INSERT INTO a SELECT n % 3, sumState(n), maxState(to_string(n)) FROM src GROUP BY n % 3",
            "INSERT INTO a SELECT n % 2, sumState(n), maxState(to_string(n)) FROM src WHERE n < 4 GROUP BY n % 2",
        ],
    );
    let want = values(
        &mut db,
        "SELECT k, sum(s), max(m) FROM (SELECT n % 3 AS k, n AS s, to_string(n) AS m FROM src \
         UNION ALL SELECT n % 2, n, to_string(n) FROM src WHERE n < 4) GROUP BY k ORDER BY k",
    );
    let query = "SELECT k, sumMerge(s), maxMerge(m) FROM a GROUP BY k ORDER BY k";
    assert_eq!(values(&mut db, query), want);
    run(&mut db, &["OPTIMIZE TABLE a FINAL"]);
    assert_eq!(values(&mut db, query), want);
}
