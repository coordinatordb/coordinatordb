/*!
 * `MergeColumns` merges and parts (Phase 2.6, 2.7, 3.3, 5.2): `OPTIMIZE TABLE` with and
 * without `FINAL`, the background merge a commit plans, the parts `system.data_parts` lists,
 * Every merge must keep the rows a scan
 * returns, leave out the rows a `DELETE FROM` removed, and leave the rows in key order.
 *
 * A test of `OPTIMIZE TABLE` keeps the background merges of its table stopped
 * ([`table_with_parts`]), so the parts it counts are those its statements leave. A test of a
 * mutation cannot: `SYSTEM STOP MERGES` stops mutations too, and a statement waiting for one would
 * wait forever. Its table has [`NO_BACKGROUND_MERGES`], or a single part, which no merge selects.
 */

mod test_paths;

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use coordinator::ErrorCode;
use coordinator_engine::Engine;
use coordinator_types::Value;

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

/** The names of the active parts of `table`, in block order. */
fn parts(db: &mut Box<dyn Engine>, table: &str) -> Vec<String> {
    rows(
        db,
        &format!(
            "SELECT data_part_name FROM system.data_parts WHERE is_active AND table_name = '{table}'"
        ),
    )
}

/** A new, empty directory for a database on disk, removed by [`Dir`]'s drop. */
struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "coordinator_mergecolumns_merge_{}_{n}",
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

/** A database in memory with the built-in engines. */
fn memory() -> Box<dyn Engine> {
    coordinator_engine::open_in_memory().expect("open in memory")
}

/**
 * `t(k, v)` sorted by `k`, its background merges stopped, and one part per statement of
 * `inserts`.
 */
fn table_with_parts(db: &mut Box<dyn Engine>, settings: &str, inserts: &[&str]) {
    run(
        db,
        &[
            &format!(
                "CREATE TABLE t(k Int64,  v String) ENGINE = MergeColumns ORDER BY k \
             SETTINGS index_step = 2{settings}"
            ),
            "SYSTEM STOP MERGES t",
        ],
    );
    run(db, inserts);
}

/**
 * A table's settings that no background merge fits, so its parts stay until `OPTIMIZE TABLE ...
 * FINAL` merges them, while its mutations run.
 */
const NO_BACKGROUND_MERGES: &str = ", max_merge_bytes = 1, max_merge_bytes_when_busy = 1";

/** `t(k, v)` sorted by `k`, its merges and mutations running, and one part per statement of `inserts`. */
fn table_for_mutations(db: &mut Box<dyn Engine>, settings: &str, inserts: &[&str]) {
    run(
        db,
        &[&format!(
            "CREATE TABLE t(k Int64,  v String) ENGINE = MergeColumns ORDER BY k \
         SETTINGS index_step = 2{settings}"
        )],
    );
    run(db, inserts);
}

/**
 * Run `sql` (an `OPTIMIZE TABLE t` among them) with the merges of `t` started for it
 * alone: `OPTIMIZE TABLE` refuses a table whose merges are stopped. `SYSTEM START MERGES`
 * may plan a background merge, which `OPTIMIZE TABLE` cancels; one that finished first
 * merged the range the same selection takes, so the parts are those `sql` leaves.
 */
fn optimize(db: &mut Box<dyn Engine>, sql: &[&str]) {
    run(db, &["SYSTEM START MERGES t"]);
    run(db, sql);
    run(db, &["SYSTEM STOP MERGES t"]);
}

/**
 * Wait until `t` has `count` active parts: the pool publishes a background merge itself, for
 * an in-memory database too, and this only looks at the table.
 *
 * # Panics
 *
 * When `t` does not get there within a minute.
 */
fn wait_for_parts(db: &mut Box<dyn Engine>, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while parts(db, "t").len() != count {
        assert!(
            Instant::now() < deadline,
            "t did not get to {count} parts: {:?}",
            parts(db, "t")
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

/** Five statements, five parts, whose keys interleave. */
const FIVE_INSERTS: &[&str] = &[
    "INSERT INTO t VALUES (5, 'e'), (1, 'a'), (9, 'i')",
    "INSERT INTO t VALUES (2, 'b'), (8, 'h')",
    "INSERT INTO t VALUES (4, 'd'), (1, 'a2')",
    "INSERT INTO t VALUES (7, 'g'), (3, 'c'), (6, 'f')",
    "INSERT INTO t VALUES (0, 'z')",
];

/** The rows of [`FIVE_INSERTS`] in key order; equal keys in the order they were inserted. */
const FIVE_SORTED: &[&str] = &[
    "0|z", "1|a", "1|a2", "2|b", "3|c", "4|d", "5|e", "6|f", "7|g", "8|h", "9|i",
];

#[test]
fn optimize_merges_the_parts_it_selects_into_one_in_key_order() {
    let mut db = memory();
    table_with_parts(&mut db, "", FIVE_INSERTS);
    assert_eq!(
        parts(&mut db, "t"),
        [
            "all_1_1_0",
            "all_2_2_0",
            "all_3_3_0",
            "all_4_4_0",
            "all_5_5_0"
        ]
    );
    optimize(&mut db, &["OPTIMIZE TABLE t"]);
    // Equal small parts: the best range is all of them.
    assert_eq!(parts(&mut db, "t"), ["all_1_5_1"]);
    // One part: a scan without ORDER BY reads it in key order.
    assert_eq!(rows(&mut db, "SELECT k, v FROM t"), FIVE_SORTED);
    assert_eq!(
        rows(
            &mut db,
            "SELECT row_count, merge_depth, min_source_block, max_source_block, mark_count FROM system.data_parts WHERE is_active AND table_name = 't'"
        ),
        ["11|1|1|5|6"]
    );
    // One part: OPTIMIZE leaves it, and FINAL rewrites it one level deeper every time, as
    // The engine does.
    optimize(&mut db, &["OPTIMIZE TABLE t"]);
    assert_eq!(parts(&mut db, "t"), ["all_1_5_1"]);
    optimize(&mut db, &["OPTIMIZE TABLE t FINAL"]);
    assert_eq!(parts(&mut db, "t"), ["all_1_5_2"]);
    optimize(&mut db, &["OPTIMIZE TABLE t FINAL"]);
    assert_eq!(parts(&mut db, "t"), ["all_1_5_3"]);
    assert_eq!(rows(&mut db, "SELECT k, v FROM t"), FIVE_SORTED);
}

#[test]
fn optimize_final_merges_in_rounds_of_max_merge_parts() {
    let mut db = memory();
    table_with_parts(&mut db, ", max_merge_parts = 2", FIVE_INSERTS);
    optimize(&mut db, &["OPTIMIZE TABLE t FINAL"]);
    // Rounds: [1 2] [3 4] [5] → [1-2 3-4] [5] → [1-5].
    assert_eq!(parts(&mut db, "t"), ["all_1_5_3"]);
    assert_eq!(rows(&mut db, "SELECT k, v FROM t"), FIVE_SORTED);
    // A merge keeps rows the key orders equal in the order they were inserted.
    assert_eq!(rows(&mut db, "SELECT v FROM t WHERE k = 1"), ["a", "a2"]);
}

#[test]
fn a_commit_plans_a_background_merge_once_a_range_is_balanced() {
    let mut db = memory();
    run(
        &mut db,
        &["CREATE TABLE t(k Int64) ENGINE = MergeColumns ORDER BY k"],
    );
    for k in 1..=4 {
        run(&mut db, &[&format!("INSERT INTO t VALUES ({k})")]);
    }
    // Four equal parts: the background selection merges at least five equal parts (its
    // base), so nothing merges.
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(parts(&mut db, "t").len(), 4);
    // A fifth part of exactly their size: the balance is exact while the parts are young.
    run(&mut db, &["INSERT INTO t VALUES (5)"]);
    wait_for_parts(&mut db, 1);
    assert_eq!(parts(&mut db, "t"), ["all_1_5_1"]);
    assert_eq!(rows(&mut db, "SELECT k FROM t"), ["1", "2", "3", "4", "5"]);
}

/**
 * Five parts a few bytes apart are not balanced for a commit's selection (the key 0 compresses
 * smaller than the others), but they are once their age lowers its base, from 10 s on. As in
 * The engine, which selects again by itself, the table merges them with no further statement.
 */
#[test]
fn parts_a_commit_left_unbalanced_merge_as_they_age() {
    let mut db = memory();
    run(
        &mut db,
        &["CREATE TABLE t(k Int64) ENGINE = MergeColumns ORDER BY k"],
    );
    for k in [1, 2, 3, 4, 0] {
        run(&mut db, &[&format!("INSERT INTO t VALUES ({k})")]);
    }
    let sizes = rows(
        &mut db,
        "SELECT DISTINCT storage_bytes FROM system.data_parts WHERE is_active AND table_name = 't'",
    );
    assert_eq!(sizes.len(), 2, "the parts are not of one size: {sizes:?}");
    wait_for_parts(&mut db, 1);
    assert_eq!(parts(&mut db, "t"), ["all_1_5_1"]);
    assert_eq!(rows(&mut db, "SELECT k FROM t"), ["0", "1", "2", "3", "4"]);
}

#[test]
fn system_parts_lists_the_parts_of_every_table_with_parts() {
    let mut db = memory();
    table_with_parts(&mut db, "", &["INSERT INTO t VALUES (1, 'a')"]);
    run(
        &mut db,
        &[
            "CREATE TABLE b(a Int64) ENGINE = Memory",
            "INSERT INTO b VALUES (1)",
            "CREATE VIEW w AS SELECT 1 AS a",
            "CREATE DATABASE aux",
            "CREATE TABLE aux.t(k Int64) ENGINE = MergeColumns ORDER BY k",
            "SYSTEM STOP MERGES aux.t",
            "INSERT INTO aux.t VALUES (1), (2)",
            "INSERT INTO aux.t VALUES (3)",
            "CREATE TEMPORARY TABLE tt(k Int64) ENGINE = MergeColumns ORDER BY k",
            "INSERT INTO tt VALUES (1)",
        ],
    );
    // Every database's tables, by database, table, then block order. An engine that keeps
    // no parts (Memory) and a view have none. A temporary table is listed too, as the engine
    // lists it, with an empty database.
    assert_eq!(
        rows(
            &mut db,
            "SELECT database_name, table_name, data_part_name, object_name, row_count, is_active FROM system.data_parts"
        ),
        [
            "|tt|all_1_1_0|all_1_1_0|1|1",
            "aux|t|all_1_1_0|all_1_1_0|2|1",
            "aux|t|all_2_2_0|all_2_2_0|1|1",
            "default|t|all_1_1_0|all_1_1_0|1|1"
        ]
    );
    // A condition on the database and the table selects the parts of one table.
    assert_eq!(
        rows(
            &mut db,
            "SELECT data_part_name FROM system.data_parts WHERE database_name = 'aux' AND table_name = 't'"
        ),
        ["all_1_1_0", "all_2_2_0"]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT data_part_name FROM system.data_parts WHERE database_name = 'default' AND table_name IN ('t', 'b', 'w')"
        ),
        ["all_1_1_0"]
    );
    // Names are compared as written: the reference's names are case-sensitive.
    assert!(
        rows(
            &mut db,
            "SELECT data_part_name FROM system.data_parts WHERE table_name = 'T'"
        )
        .is_empty()
    );
    let types = db
        .query("SELECT data_part_name, row_count, storage_bytes, merge_depth, min_source_block, max_source_block, mark_count FROM system.data_parts")
        .expect("system.data_parts")
        .types;
    let types: Vec<String> = types.iter().map(|t| t.to_string()).collect();
    assert_eq!(
        types,
        [
            "String", "UInt64", "UInt64", "UInt32", "Int64", "Int64", "UInt64"
        ]
    );
    // A join reads the parts of the tables the other side names.
    assert_eq!(
        rows(
            &mut db,
            "SELECT n.x, p.row_count FROM (SELECT 't' AS x UNION ALL SELECT 'b') AS n \
             JOIN system.data_parts AS p ON p.database_name = 'default' AND p.table_name = n.x"
        ),
        ["t|1"]
    );
    // The table function system.data_parts replaced is gone.
    let err = db
        .query("SELECT * FROM table_parts('t')")
        .expect_err("table_parts");
    assert_eq!(err.error_code(), ErrorCode::UnknownFunction, "{err}");
}

#[test]
fn system_parts_reports_the_files_on_disk() {
    let dir = Dir::new();
    let mut db = coordinator_engine::open(&dir.0).expect("open on disk");
    table_with_parts(
        &mut db,
        "",
        &[
            "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')",
            "INSERT INTO t VALUES (4, 'd')",
        ],
    );
    let listed = rows(
        &mut db,
        "SELECT data_part_name, storage_bytes, file_count, part_directory FROM system.data_parts WHERE table_name = 't'",
    );
    let table_dirs = test_paths::table_directories(&dir.0);
    assert_eq!(table_dirs.len(), 1, "{table_dirs:?}");
    let mut on_disk: Vec<String> = std::fs::read_dir(&table_dirs[0])
        .expect("table directory")
        .map(|e| {
            let part = e
                .expect("entry")
                .path()
                .canonicalize()
                .expect("absolute part path");
            let files: Vec<u64> = std::fs::read_dir(&part)
                .expect("part")
                .map(|f| f.expect("file").metadata().expect("metadata").len())
                .collect();
            let bytes: u64 = files.iter().sum();
            let name = part
                .file_name()
                .expect("name")
                .to_string_lossy()
                .into_owned();
            format!("{name}|{bytes}|{}|{}/", files.len(), part.to_string_lossy())
        })
        .collect();
    on_disk.sort();
    assert_eq!(listed, on_disk);
}

/** The total `bytes_on_disk` of the active parts of `t`. */
fn bytes(db: &mut Box<dyn Engine>) -> u64 {
    rows(
        db,
        "SELECT storage_bytes FROM system.data_parts WHERE is_active AND table_name = 't'",
    )
    .iter()
    .map(|b| b.parse::<u64>().expect("bytes"))
    .sum()
}

#[test]
fn a_delete_keeps_the_parts_and_a_merge_leaves_its_rows_out() {
    let mut db = memory();
    table_for_mutations(&mut db, NO_BACKGROUND_MERGES, FIVE_INSERTS);
    let before = bytes(&mut db);
    run(&mut db, &["DELETE FROM t WHERE k IN (1, 5, 8)"]);
    // a part's `rows` counts the rows it holds, removed ones included;
    // `count()` subtracts them. The mutation took one number from the table's block counter, and
    // every part below it gets it, those it found nothing in too.
    assert_eq!(
        rows(
            &mut db,
            "SELECT data_part_name, row_count FROM system.data_parts WHERE is_active AND table_name = 't'"
        ),
        [
            "all_1_1_0_6|3",
            "all_2_2_0_6|2",
            "all_3_3_0_6|2",
            "all_4_4_0_6|3",
            "all_5_5_0_6|1"
        ]
    );
    assert_eq!(rows(&mut db, "SELECT count() FROM t"), ["7"]);
    assert_eq!(rows(&mut db, "SELECT count() FROM t WHERE k >= 4"), ["4"]);
    let left = ["0|z", "2|b", "3|c", "4|d", "6|f", "7|g", "9|i"];
    assert_eq!(rows(&mut db, "SELECT k, v FROM t ORDER BY k"), left);
    run(&mut db, &["OPTIMIZE TABLE t FINAL"]);
    // The merged part takes the version of its inputs.
    assert_eq!(
        rows(
            &mut db,
            "SELECT data_part_name, row_count FROM system.data_parts WHERE is_active AND table_name = 't'"
        ),
        ["all_1_5_1_6|7"]
    );
    assert!(
        bytes(&mut db) < before,
        "the merged part is smaller than its inputs"
    );
    assert_eq!(rows(&mut db, "SELECT k, v FROM t"), left);
    assert_eq!(rows(&mut db, "SELECT count() FROM t"), ["7"]);
}

#[test]
fn optimize_final_rewrites_a_lone_part_with_removed_rows() {
    let mut db = memory();
    table_for_mutations(
        &mut db,
        "",
        &["INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')"],
    );
    // Without FINAL a lone part stays as it is, removed rows and all.
    run(
        &mut db,
        &["DELETE FROM t WHERE k % 2 = 0", "OPTIMIZE TABLE t"],
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT data_part_name, row_count FROM system.data_parts WHERE is_active AND table_name = 't'"
        ),
        ["all_1_1_0_2|5"]
    );
    // FINAL rewrites it one level up, and the part keeps its
    // version.
    run(&mut db, &["OPTIMIZE TABLE t FINAL"]);
    assert_eq!(
        rows(
            &mut db,
            "SELECT data_part_name, row_count, mark_count FROM system.data_parts WHERE is_active AND table_name = 't'"
        ),
        ["all_1_1_1_2|3|2"]
    );
    assert_eq!(rows(&mut db, "SELECT k, v FROM t"), ["1|a", "3|c", "5|e"]);
    // With no removed row it is rewritten all the same.
    run(&mut db, &["OPTIMIZE TABLE t FINAL"]);
    assert_eq!(parts(&mut db, "t"), ["all_1_1_2_2"]);
}

/**
 * A part whose every row is removed stays active, its rows all masked: only
 * `OPTIMIZE TABLE ... FINAL` takes it away. It leaves a part of no rows, which covers what the
 * merge replaced and goes after them.
 */
#[test]
fn a_part_whose_every_row_is_removed_stays_until_optimize_final() {
    let mut db = memory();
    table_for_mutations(
        &mut db,
        &format!(", old_parts_retention = 0{NO_BACKGROUND_MERGES}"),
        &[
            "INSERT INTO t VALUES (1, 'a'), (2, 'b')",
            "INSERT INTO t VALUES (3, 'c')",
            "INSERT INTO t VALUES (4, 'd')",
        ],
    );
    run(&mut db, &["DELETE FROM t WHERE k >= 3"]);
    assert_eq!(
        rows(
            &mut db,
            "SELECT data_part_name, row_count FROM system.data_parts WHERE is_active AND table_name = 't'"
        ),
        ["all_1_1_0_4|2", "all_2_2_0_4|1", "all_3_3_0_4|1"]
    );
    assert_eq!(rows(&mut db, "SELECT count() FROM t"), ["2"]);
    // An update of every row changes the rows where they are, and leaves the masks; the parts stay.
    run(
        &mut db,
        &["CHANGE TABLE t UPDATE v = upper(v) WHERE 1 SETTINGS wait_for_mutations = 2"],
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT data_part_name, row_count FROM system.data_parts WHERE is_active AND table_name = 't'"
        ),
        ["all_1_1_0_5|2", "all_2_2_0_5|1", "all_3_3_0_5|1"]
    );
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
        ["1|A", "2|B"]
    );
    run(&mut db, &["DELETE FROM t WHERE 1"]);
    assert_eq!(
        parts(&mut db, "t"),
        ["all_1_1_0_6", "all_2_2_0_6", "all_3_3_0_6"]
    );
    assert_eq!(rows(&mut db, "SELECT count() FROM t"), ["0"]);
    assert!(rows(&mut db, "SELECT k FROM t").is_empty());
    // The merge of the parts leaves a part of no rows, which goes once they are removed.
    run(&mut db, &["OPTIMIZE TABLE t FINAL"]);
    let deadline = Instant::now() + Duration::from_secs(60);
    while !parts(&mut db, "t").is_empty() {
        assert!(
            Instant::now() < deadline,
            "the parts of no rows did not go: {:?}",
            parts(&mut db, "t")
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(rows(&mut db, "SELECT count() FROM t"), ["0"]);
    // Block numbers go on.
    run(&mut db, &["INSERT INTO t VALUES (5, 'e')"]);
    assert_eq!(parts(&mut db, "t"), ["all_7_7_0"]);
}

/**
 * A key column cannot be updated: a row gets a new key by a delete and an
 * insert, and the merge of what they leave gives the rows in key order.
 */
#[test]
fn a_merge_after_a_row_got_a_new_key_gives_the_rows_in_key_order() {
    let mut db = memory();
    table_for_mutations(&mut db, NO_BACKGROUND_MERGES, FIVE_INSERTS);
    let err = db
        .execute("CHANGE TABLE t UPDATE k = 100 - k WHERE k % 2 = 0")
        .expect_err("an update of the key");
    assert_eq!(err.error_code(), ErrorCode::CannotUpdateColumn, "{err}");
    run(
        &mut db,
        &[
            "DELETE FROM t WHERE k % 2 = 0",
            "INSERT INTO t VALUES (100, 'z'), (98, 'b'), (96, 'd'), (94, 'f'), (92, 'h')",
        ],
    );
    let want = [
        "1|a", "1|a2", "3|c", "5|e", "7|g", "9|i", "92|h", "94|f", "96|d", "98|b", "100|z",
    ];
    assert_eq!(rows(&mut db, "SELECT k, v FROM t ORDER BY k, v"), want);
    assert_eq!(
        rows(&mut db, "SELECT k FROM t WHERE k > 95 ORDER BY k"),
        ["96", "98", "100"]
    );
    run(&mut db, &["OPTIMIZE TABLE t FINAL"]);
    // The mutation took the number 6 and the block of the new rows the next. That block needs no
    // mutation, so the parts are at one version and merge.
    assert_eq!(parts(&mut db, "t"), ["all_1_7_1_6"]);
    assert_eq!(rows(&mut db, "SELECT k, v FROM t"), want);
}
