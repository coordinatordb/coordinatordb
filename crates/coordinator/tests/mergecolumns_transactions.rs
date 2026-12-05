/*! MergeColumns publishes complete blocks, keeps reader snapshots and recovers mutations after restart. */

mod test_paths;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use coordinator::ErrorCode;
use coordinator_engine::{Engine, EngineRegistry};
use coordinator_storage_mergecolumns::{MergeColumnsEngine, Observer};
use coordinator_types::Value;

const WAIT: Duration = Duration::from_secs(20);

fn run(db: &mut Box<dyn Engine>, sql: &[&str]) {
    for statement in sql {
        db.execute(statement)
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
}

fn fails(db: &mut Box<dyn Engine>, sql: &str, code: ErrorCode) {
    let err = db.execute(sql).expect_err(sql);
    assert_eq!(err.error_code(), code, "{sql}: {err}");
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

fn parts(db: &mut Box<dyn Engine>, table: &str) -> Vec<String> {
    rows(
        db,
        &format!(
            "SELECT data_part_name FROM system.data_parts WHERE is_active AND table_name = '{table}'"
        ),
    )
}

struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "coordinator_mergecolumns_transactions_{}_{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        Dir(path)
    }

    fn open(&self) -> Box<dyn Engine> {
        coordinator_engine::open(&self.0).expect("open on disk")
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Armed {
    table: String,
    reached: Sender<()>,
    release: Receiver<()>,
}

#[derive(Default)]
struct Gate {
    armed: Mutex<Option<Armed>>,
}

impl Observer for Gate {
    fn columns_read(&self, table: &str, _positions: &[usize]) {
        let armed = {
            let mut armed = self.armed.lock().unwrap();
            match &*armed {
                Some(a) if a.table == table => armed.take(),
                _ => None,
            }
        };
        if let Some(armed) = armed {
            let _ = armed.reached.send(());
            let _ = armed.release.recv_timeout(WAIT);
        }
    }
}

struct Gated {
    dir: Dir,
    gate: Arc<Gate>,
    registry: Arc<EngineRegistry>,
}

impl Gated {
    fn new() -> Gated {
        let gate = Arc::new(Gate::default());
        let mut registry = EngineRegistry::new();
        registry
            .register(Arc::new(MergeColumnsEngine::with_observer(
                Arc::clone(&gate) as Arc<dyn Observer>,
            )))
            .expect("one MergeColumns engine");
        Gated {
            dir: Dir::new(),
            gate,
            registry: Arc::new(registry),
        }
    }

    fn open(&self) -> Box<dyn Engine> {
        coordinator_engine::open_with(&self.dir.0, Arc::clone(&self.registry))
            .expect("open on disk")
    }

    fn while_reading(&self, table: &str, sql: &str, during: impl FnOnce()) -> Vec<String> {
        let (reached_tx, reached) = mpsc::channel();
        let (release, release_rx) = mpsc::channel();
        *self.gate.armed.lock().unwrap() = Some(Armed {
            table: table.to_string(),
            reached: reached_tx,
            release: release_rx,
        });
        std::thread::scope(|scope| {
            let reader = scope.spawn(|| rows(&mut self.open(), sql));
            reached
                .recv_timeout(WAIT)
                .expect("the reader reaches the gate");
            during();
            let _ = release.send(());
            reader.join().expect("the reader")
        })
    }
}

fn entries(dir: &Path) -> Vec<String> {
    let Ok(read) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut names: Vec<String> = read
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

fn directories(dir: &Path) -> Vec<String> {
    let mut names = entries(dir);
    names.retain(|name| !name.starts_with("mutation_"));
    names
}

fn table_dir(db: &mut Box<dyn Engine>, dir: &Path, name: &str) -> PathBuf {
    test_paths::table_path(db, dir, name)
}

fn no_stray_files(db: &mut Box<dyn Engine>, dir: &Path, table: &str) {
    let path = table_dir(db, dir, table);
    let deadline = Instant::now() + WAIT;
    loop {
        let mut named = parts(db, table);
        named.sort();
        let on_disk = directories(&path);
        if on_disk == named {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the table directory holds {on_disk:?}, its active parts are {named:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn numbers(n: u64) -> String {
    format!(
        "(WITH RECURSIVE c(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM c WHERE n < {}) SELECT n FROM c)",
        n - 1
    )
}

#[test]
fn an_insert_cuts_its_rows_into_parts_of_max_insert_batch_rows() {
    let mut db = coordinator_engine::open_in_memory().expect("open in memory");
    run(
        &mut db,
        &[
            "CREATE TABLE t(k Int64,  v String) ENGINE = MergeColumns ORDER BY k \
         SETTINGS max_insert_batch_rows = 100",
            "SYSTEM STOP MERGES t",
            &format!(
                "INSERT INTO t SELECT 1000 - n, to_string(n) FROM {} c",
                numbers(250)
            ),
        ],
    );
    assert_eq!(parts(&mut db, "t"), ["all_1_1_0", "all_2_2_0", "all_3_3_0"]);
    assert_eq!(
        rows(
            &mut db,
            "SELECT row_count FROM system.data_parts WHERE table_name = 't'"
        ),
        ["100", "100", "50"]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT count(), min(k), max(k), count(DISTINCT v) FROM t"
        ),
        ["250|751|1000|250"]
    );

    assert_eq!(
        rows(&mut db, "SELECT k FROM t LIMIT 3"),
        ["901", "902", "903"]
    );
}

#[test]
fn too_many_parts_refuses_an_insert_at_its_first_row() {
    let mut db = coordinator_engine::open_in_memory().expect("open in memory");
    run(
        &mut db,
        &[
            "CREATE TABLE t(k Int64) ENGINE = MergeColumns ORDER BY k \
         SETTINGS part_limit = 2",
            "INSERT INTO t VALUES (1)",
            "INSERT INTO t VALUES (2)",
            "INSERT INTO t SELECT 1 WHERE 0",
        ],
    );
    fails(&mut db, "INSERT INTO t VALUES (3)", ErrorCode::TooManyParts);
    assert_eq!(rows(&mut db, "SELECT k FROM t ORDER BY k"), ["1", "2"]);
    run(&mut db, &["OPTIMIZE TABLE t", "INSERT INTO t VALUES (3)"]);
    assert_eq!(parts(&mut db, "t"), ["all_1_2_1", "all_3_3_0"]);
    fails(&mut db, "INSERT INTO t VALUES (4)", ErrorCode::TooManyParts);
    assert_eq!(rows(&mut db, "SELECT count() FROM t"), ["3"]);
}

#[test]
fn a_failed_insert_publishes_none_of_its_blocks_and_leaves_no_other_file() {
    let dir = Dir::new();
    let mut db = dir.open();
    run(
        &mut db,
        &[
            "CREATE TABLE t(k Int64,  v String, CONSTRAINT check_0 CHECK (k < 10)) ENGINE = MergeColumns ORDER BY k \
         SETTINGS max_insert_batch_rows = 1, old_parts_retention = 0",
            "SYSTEM STOP MERGES t",
            "INSERT INTO t VALUES (1, 'a')",
            "INSERT INTO t VALUES (2, 'b')",
        ],
    );
    for sql in [
        "INSERT INTO t VALUES (3, 'c'), (4, 'd'), (10, 'e')",
        "INSERT INTO t VALUES (5, 'e'), (10, 'f')",
    ] {
        fails(&mut db, sql, ErrorCode::CheckViolation);
        assert_eq!(parts(&mut db, "t"), ["all_1_1_0", "all_2_2_0"]);
        assert_eq!(rows(&mut db, "SELECT k, v FROM t ORDER BY k"), ["1|a", "2|b"]);
        no_stray_files(&mut db, &dir.0, "t");
    }

    run(
        &mut db,
        &["CHANGE TABLE t MODIFY SETTING max_insert_batch_rows = 2"],
    );
    fails(
        &mut db,
        "INSERT INTO t VALUES (6, 'g'), (7, 'h'), (8, 'i'), (10, 'j')",
        ErrorCode::CheckViolation,
    );
    assert_eq!(rows(&mut db, "SELECT k, v FROM t ORDER BY k"), ["1|a", "2|b"]);
    no_stray_files(&mut db, &dir.0, "t");

    run(&mut db, &["INSERT INTO t VALUES (9, 'k')"]);
    let kept = ["1|a", "2|b", "9|k"];
    assert_eq!(rows(&mut db, "SELECT k, v FROM t ORDER BY k"), kept);
    assert_eq!(parts(&mut db, "t"), ["all_1_1_0", "all_2_2_0", "all_3_3_0"]);

    let tables = test_paths::table_directories(&dir.0);
    fails(
        &mut db,
        "CREATE TABLE c ENGINE = MergeColumns ORDER BY k SETTINGS max_insert_batch_rows = 1 AS SELECT k, 1 % (k - 3) AS z FROM t",
        ErrorCode::IllegalDivision,
    );
    fails(&mut db, "SELECT * FROM c", ErrorCode::UnknownTable);
    assert_eq!(test_paths::table_directories(&dir.0), tables);

    run(
        &mut db,
        &[
            "SYSTEM START MERGES t",
            "OPTIMIZE TABLE t FINAL",
            "SYSTEM STOP MERGES t",
        ],
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT min_source_block, max_source_block FROM system.data_parts WHERE is_active AND table_name = 't'"
        ),
        ["1|3"]
    );
    no_stray_files(&mut db, &dir.0, "t");
    drop(db);
    let mut db = dir.open();
    assert_eq!(rows(&mut db, "SELECT k, v FROM t ORDER BY k"), kept);
    no_stray_files(&mut db, &dir.0, "t");
}

#[test]
fn an_insert_started_before_column_rename_refuses_stale_publication() {
    let dir = Dir::new();
    let mut writer = dir.open();
    let mut ddl = dir.open();
    run(
        &mut writer,
        &["CREATE TABLE t(k Int64, a Int64) ENGINE = MergeColumns ORDER BY k"],
    );
    writer
        .query_batch_records_with_settings("INSERT INTO t", "csv", &["1,10".to_owned()], &[], false)
        .unwrap();
    run(&mut ddl, &["CHANGE TABLE t RENAME COLUMN a TO b"]);

    let error = writer
        .query_batch_records_with_settings("INSERT INTO t", "csv", &["2,20".to_owned()], &[], true)
        .unwrap_err();
    assert_eq!(error.error_code(), ErrorCode::ConcurrentDdl);
    assert_eq!(rows(&mut ddl, "SELECT b FROM t"), Vec::<String>::new());
    no_stray_files(&mut ddl, &dir.0, "t");

    run(&mut ddl, &["INSERT INTO t VALUES (3, 30)"]);
    assert_eq!(rows(&mut ddl, "SELECT b FROM t"), ["30"]);
    drop((writer, ddl));
    assert_eq!(rows(&mut dir.open(), "SELECT b FROM t"), ["30"]);
}

#[test]
fn a_reader_keeps_its_parts_while_another_connection_merges_them() {
    let db = Gated::new();
    let mut writer = db.open();
    run(
        &mut writer,
        &[
            "CREATE TABLE t(k Int64) ENGINE = MergeColumns ORDER BY k SETTINGS old_parts_retention = 0",
            "INSERT INTO t VALUES (2), (4)",
            "INSERT INTO t VALUES (1), (3)",
        ],
    );
    let table = table_dir(&mut writer, &db.dir.0, "t");

    let seen = db.while_reading("t", "SELECT k FROM t", || {
        run(&mut writer, &["OPTIMIZE TABLE t FINAL"]);
        assert_eq!(parts(&mut writer, "t"), ["all_1_2_1"]);

        std::thread::sleep(Duration::from_millis(2500));
        assert_eq!(entries(&table), ["all_1_1_0", "all_1_2_1", "all_2_2_0"]);
    });
    assert_eq!(seen, ["2", "4", "1", "3"]);

    no_stray_files(&mut writer, &db.dir.0, "t");
    assert_eq!(entries(&table), ["all_1_2_1"]);
    assert_eq!(rows(&mut writer, "SELECT k FROM t"), ["1", "2", "3", "4"]);
}

#[test]
fn a_table_created_again_after_a_failed_create_reads_its_own_rows() {
    let dir = Dir::new();
    let mut db = dir.open();
    let mut other = dir.open();
    let clause =
        "ENGINE = MergeColumns ORDER BY k SETTINGS index_step = 2, max_insert_batch_rows = 2";
    run(
        &mut db,
        &[
            "CREATE TABLE source(k Int64,  v String)",
            "INSERT INTO source VALUES (1, 'a'), (2, 'b'), (3, 'c')",
        ],
    );

    fails(
        &mut db,
        &format!("CREATE TABLE t {clause} AS SELECT k, v, 1 % (k - 3) AS z FROM source"),
        ErrorCode::IllegalDivision,
    );
    fails(&mut db, "SELECT * FROM t", ErrorCode::UnknownTable);

    run(
        &mut db,
        &[
            &format!("CREATE TABLE t(k Int64,  v String) {clause}"),
            "SYSTEM STOP MERGES t",
            "INSERT INTO t VALUES (10, 'x'), (20, 'y')",
            "INSERT INTO t VALUES (30, 'z'), (40, 'w')",
        ],
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT object_name FROM system.table_catalog WHERE database_name = 'default' ORDER BY object_name"
        ),
        ["source", "t"]
    );
    assert_eq!(parts(&mut db, "t"), ["all_1_1_0", "all_2_2_0"]);
    for connection in [&mut db, &mut other] {
        assert_eq!(
            rows(connection, "SELECT k, v FROM t WHERE k >= 2"),
            ["10|x", "20|y", "30|z", "40|w"]
        );
        assert_eq!(
            rows(connection, "SELECT count() FROM t WHERE k >= 40"),
            ["1"]
        );
    }

    run(
        &mut other,
        &["SYSTEM START MERGES t", "OPTIMIZE TABLE t FINAL"],
    );
    assert_eq!(
        rows(&mut db, "SELECT k FROM t WHERE k > 10"),
        ["20", "30", "40"]
    );
    drop((db, other));
    let mut db = dir.open();
    assert_eq!(
        rows(&mut db, "SELECT k FROM t WHERE k > 10"),
        ["20", "30", "40"]
    );
}

#[test]
fn drop_rename_and_create_as_select() {
    let gated = Gated::new();
    let mut db = gated.open();
    run(
        &mut db,
        &[
            "CREATE TABLE t(k Int64,  v String) ENGINE = MergeColumns ORDER BY k",
            "INSERT INTO t VALUES (2, 'b'), (1, 'a')",
        ],
    );
    let table = table_dir(&mut db, &gated.dir.0, "t");
    let seen = gated.while_reading("t", "SELECT k, v FROM t", || {
        run(&mut db, &["RENAME TABLE t TO u"]);
    });
    assert_eq!(seen, ["1|a", "2|b"]);
    assert_eq!(rows(&mut db, "SELECT k, v FROM u"), ["1|a", "2|b"]);
    assert_eq!(table_dir(&mut db, &gated.dir.0, "u"), table);

    run(
        &mut db,
        &[
            "CREATE TABLE c ENGINE = MergeColumns ORDER BY (v,  k) AS SELECT k * 10 AS k, v FROM u",
            "INSERT INTO c VALUES (5, 'a')",
            "OPTIMIZE TABLE c FINAL",
        ],
    );
    assert_eq!(rows(&mut db, "SELECT k, v FROM c"), ["5|a", "10|a", "20|b"]);

    run(&mut db, &["DROP TABLE u SYNC"]);
    assert!(!table.exists(), "{table:?}");
    drop(db);
    let mut db = gated.open();
    assert_eq!(rows(&mut db, "SELECT k, v FROM c"), ["5|a", "10|a", "20|b"]);
    fails(&mut db, "SELECT * FROM u", ErrorCode::UnknownTable);
}

#[test]
fn temporary_and_in_memory_tables() {
    let dir = Dir::new();
    let mut db = dir.open();
    run(
        &mut db,
        &[
            "CREATE TEMPORARY TABLE tt(k Int64, v String) ENGINE = MergeColumns ORDER BY k",
            "INSERT INTO tt VALUES (2, 'b')",
            "INSERT INTO tt VALUES (1, 'a')",
            "OPTIMIZE TABLE tt FINAL",
        ],
    );
    assert_eq!(rows(&mut db, "SELECT k, v FROM tt"), ["1|a", "2|b"]);
    assert_eq!(
        rows(
            &mut db,
            "SELECT data_part_name FROM system.data_parts WHERE is_active AND database_name = '' AND table_name = 'tt'"
        ),
        ["all_1_2_1"]
    );
    let temporary_paths = test_paths::table_directories(&dir.0);
    assert_eq!(
        temporary_paths.len(),
        1,
        "a session owns the temporary table's UUID directory"
    );
    drop(db);
    assert!(
        !temporary_paths[0].exists(),
        "session end retires the temporary table's files"
    );
    let mut db = dir.open();
    fails(&mut db, "SELECT * FROM tt", ErrorCode::UnknownTable);

    let mut memory = coordinator_engine::open_in_memory().expect("open in memory");
    run(
        &mut memory,
        &[
            "CREATE TABLE m(k Int64) ENGINE = MergeColumns ORDER BY k",
            "INSERT INTO m VALUES (3), (1)",
        ],
    );
    fails(
        &mut memory,
        "INSERT INTO m VALUES (2), (4 % 0)",
        ErrorCode::IllegalDivision,
    );
    assert_eq!(rows(&mut memory, "SELECT k FROM m"), ["1", "3"]);
}

#[test]
fn a_reader_does_not_see_a_removal_committed_after_it_began() {
    let db = Gated::new();
    let mut writer = db.open();
    run(
        &mut writer,
        &[
            "CREATE TABLE t(k Int64,  v String) ENGINE = MergeColumns ORDER BY k \
         SETTINGS index_step = 2, old_parts_retention = 0",
            "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')",
            "DELETE FROM t WHERE k = 1",
        ],
    );
    let table = table_dir(&mut writer, &db.dir.0, "t");

    let read = "SELECT k, v, (SELECT count() FROM t), (SELECT count() FROM t WHERE k >= 3) FROM t";
    let seen = db.while_reading("t", &format!("{read} UNION ALL {read}"), || {
        run(
            &mut writer,
            &[
                "DELETE FROM t WHERE k <= 3",
                "CHANGE TABLE t UPDATE v = 'x' WHERE k = 5 SETTINGS wait_for_mutations = 2",
            ],
        );
        assert_eq!(
            rows(&mut writer, "SELECT k, v FROM t ORDER BY k"),
            ["4|d", "5|x"]
        );
        assert_eq!(parts(&mut writer, "t"), ["all_1_1_0_4"]);

        let deadline = Instant::now() + WAIT;
        while directories(&table) != ["all_1_1_0_2", "all_1_1_0_4"] {
            assert!(
                Instant::now() < deadline,
                "the table directory holds {:?}",
                directories(&table)
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    });
    let all = ["2|b|4|3", "3|c|4|3", "4|d|4|3", "5|e|4|3"];
    assert_eq!(seen, [all, all].concat());
    no_stray_files(&mut writer, &db.dir.0, "t");
    assert_eq!(directories(&table), ["all_1_1_0_4"]);
    assert_eq!(
        rows(&mut writer, "SELECT k, v FROM t ORDER BY k"),
        ["4|d", "5|x"]
    );
    assert_eq!(rows(&mut writer, "SELECT count() FROM t"), ["2"]);
}

fn failed_mutation(db: &mut Box<dyn Engine>) -> Vec<String> {
    rows(
        db,
        "SELECT last_failed_part_name, last_error_name FROM system.table_changes WHERE table_name = 't' AND is_complete = 0",
    )
}

#[test]
fn a_failed_mutation_leaves_the_part_it_failed_on_as_it_was() {
    let dir = Dir::new();
    let mut db = dir.open();
    run(
        &mut db,
        &[
            "CREATE TABLE t(k Int64,  v String) ENGINE = MergeColumns ORDER BY k SETTINGS old_parts_retention = 0",
            "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')",
        ],
    );
    let want = ["1|a", "2|b", "3|c"];
    for (sql, code) in [
        (
            "CHANGE TABLE t UPDATE k = k * 4 WHERE 1",
            ErrorCode::CannotUpdateColumn,
        ),
        ("DELETE FROM t", ErrorCode::SyntaxError),
    ] {
        fails(&mut db, sql, code);
        assert_eq!(
            rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
            want,
            "{sql}"
        );
        assert_eq!(parts(&mut db, "t"), ["all_1_1_0"], "{sql}");
    }
    assert!(
        failed_mutation(&mut db).is_empty(),
        "a refused statement queues no mutation"
    );

    for sql in [
        "DELETE FROM t WHERE 1 % (k - 3) = 0",
        "CHANGE TABLE t DELETE WHERE 1 % (k - 3) = 0 SETTINGS wait_for_mutations = 2",
        "CHANGE TABLE t UPDATE v = 'x' WHERE 1 % (k - 3) = 0 SETTINGS wait_for_mutations = 2",
    ] {
        fails(&mut db, sql, ErrorCode::Unfinished);
        assert_eq!(
            failed_mutation(&mut db),
            ["all_1_1_0|ILLEGAL_DIVISION"],
            "{sql}"
        );
        assert_eq!(
            rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
            want,
            "{sql}"
        );
        assert_eq!(parts(&mut db, "t"), ["all_1_1_0"], "{sql}");
        no_stray_files(&mut db, &dir.0, "t");
        run(
            &mut db,
            &["KILL MUTATION WHERE table_name = 't' AND is_complete = 0"],
        );
    }

    run(&mut db, &["DELETE FROM t WHERE k = 2"]);
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
        ["1|a", "3|c"]
    );
    assert_eq!(parts(&mut db, "t"), ["all_1_1_0_5"]);
    no_stray_files(&mut db, &dir.0, "t");
}

#[test]
fn a_mutation_that_fails_on_one_part_reaches_the_others() {
    let dir = Dir::new();
    let mut db = dir.open();
    run(
        &mut db,
        &[
            "CREATE TABLE t(k Int64,  v String) ENGINE = MergeColumns ORDER BY k \
         SETTINGS max_insert_batch_rows = 1, old_parts_retention = 0",
            "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')",
        ],
    );
    assert_eq!(parts(&mut db, "t"), ["all_1_1_0", "all_2_2_0", "all_3_3_0"]);

    fails(
        &mut db,
        "DELETE FROM t WHERE 1 % (k - 3) = 0",
        ErrorCode::Unfinished,
    );
    let deadline = Instant::now() + WAIT;
    while parts(&mut db, "t") != ["all_1_1_0_4", "all_2_2_0_4", "all_3_3_0"] {
        assert!(
            Instant::now() < deadline,
            "the parts are {:?}",
            parts(&mut db, "t")
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(failed_mutation(&mut db), ["all_3_3_0|ILLEGAL_DIVISION"]);
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
        ["1|a", "3|c"]
    );
    no_stray_files(&mut db, &dir.0, "t");
    run(
        &mut db,
        &[
            "KILL MUTATION WHERE table_name = 't' AND is_complete = 0",
            "DELETE FROM t WHERE k = 1",
        ],
    );
    assert_eq!(rows(&mut db, "SELECT k, v FROM t ORDER BY k"), ["3|c"]);
    assert_eq!(
        parts(&mut db, "t"),
        ["all_1_1_0_5", "all_2_2_0_5", "all_3_3_0_5"]
    );
    no_stray_files(&mut db, &dir.0, "t");
}
