/*!
 * Mutations of a `MergeColumns` table where a golden file cannot reach: the statements that wait
 * and those that do not, another connection's `KILL MUTATION`, the order `RENAME COLUMN` keeps, a
 * restart with mutations unfinished, and the files a mutation leaves. What a mutation does to
 * rows and parts is checked against the engine by `golden/sql_mutations` and `golden/sql_alter`.
 *
 * `SYSTEM STOP MERGES` stops mutations too, which is how a test keeps a mutation
 * pending for as long as it needs. A statement that waited then would wait forever, so only
 * another thread's statement waits, and the test ends that wait.
 */

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use coordinator::ErrorCode;
use coordinator_engine::Engine;
use coordinator_types::Value;

/** How long a test waits for what the pool does. */
const WAIT: Duration = Duration::from_secs(60);

/** Long enough for a statement that should wait to have run, had it not waited. */
const A_WHILE: Duration = Duration::from_millis(200);

/** A new database directory path, removed by the drop. */
struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("coordinator_mutations_{}_{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        Dir(path)
    }

    fn open(&self) -> Box<dyn Engine> {
        coordinator_engine::open(&self.0).expect("open the database")
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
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

/** The code and the message `sql` fails with. */
fn failure(db: &mut Box<dyn Engine>, sql: &str) -> (ErrorCode, String) {
    let err = db.execute(sql).expect_err(sql);
    (err.error_code(), err.message().to_string())
}

/** Wait for `done`, naming `what` when it never comes. */
fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + WAIT;
    while !done() {
        assert!(Instant::now() < deadline, "{what} did not happen");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/** Wait until every mutation of `table` is done. */
fn wait_for_mutations(db: &mut Box<dyn Engine>, table: &str) {
    let sql = format!(
        "SELECT count() FROM system.table_changes WHERE table_name = '{table}' AND is_complete = 0"
    );
    wait_for("the mutations to finish", || rows(db, &sql) == ["0"]);
}

/** `sql` on a connection of its own on another thread; its result when joined. */
fn on_another_connection(dir: &Dir, sql: &str) -> JoinHandle<Result<(), (ErrorCode, String)>> {
    let (path, sql) = (dir.0.clone(), sql.to_string());
    std::thread::spawn(move || {
        let mut db = coordinator_engine::open(&path).expect("open the database");
        db.execute(&sql)
            .map_err(|e| (e.error_code(), e.message().to_string()))
    })
}

/** The name and text of every mutation file under `root`, by name. */
fn mutation_files(root: &Path) -> Vec<(String, String)> {
    use coordinator_files::{DatabaseDir, FileStore};
    let Ok(store) = DatabaseDir::open(root) else {
        return Vec::new();
    };
    let mut found = Vec::new();
    let mut dirs = vec![String::new()];
    while let Some(dir) = dirs.pop() {
        let Ok(entries) = store.list(&dir) else {
            continue;
        };
        for name in entries {
            let rel = if dir.is_empty() {
                name.clone()
            } else {
                format!("{dir}/{name}")
            };
            if store.is_dir(&rel).unwrap_or(false) {
                dirs.push(rel);
            } else if name.starts_with("mutation_")
                && let Ok(file) = store.open_read(&rel)
                && let Ok(len) = file.len()
            {
                let mut bytes = vec![0u8; len as usize];
                if file.read_exact_at(&mut bytes, 0).is_ok()
                    && let Ok(text) = String::from_utf8(bytes)
                {
                    found.push((name, text));
                }
            }
        }
    }
    found.sort();
    found
}

/** A table `t(k, v)` of two parts, its merges stopped: what a mutation does stays pending. */
fn stopped_table(db: &mut Box<dyn Engine>) {
    run(
        db,
        &[
            "CREATE TABLE t(k Int64, v String) ENGINE = MergeColumns ORDER BY k",
            "SYSTEM STOP MERGES t",
            "INSERT INTO t VALUES (1, 'a'), (2, 'b')",
            "INSERT INTO t VALUES (3, 'c')",
        ],
    );
}

#[test]
fn a_statement_that_does_not_wait_leaves_the_mutation_to_the_pool() {
    let dir = Dir::new();
    let mut db = dir.open();
    stopped_table(&mut db);
    for sql in [
        "CHANGE TABLE t DELETE WHERE k = 1",
        "CHANGE TABLE t DELETE WHERE k = 2 SETTINGS wait_for_mutations = 0",
        "DELETE FROM t WHERE k = 3 SETTINGS wait_for_deletes = 0",
    ] {
        run(&mut db, &[sql]);
    }
    // Nothing ran, and the rows read as they were.
    assert_eq!(rows(&mut db, "SELECT k FROM t ORDER BY k"), ["1", "2", "3"]);
    assert_eq!(
        rows(
            &mut db,
            "SELECT count() FROM system.table_changes WHERE table_name = 't' AND is_complete = 0"
        ),
        ["3"]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT data_part_name FROM system.data_parts WHERE is_active AND table_name = 't'"
        ),
        ["all_1_1_0", "all_2_2_0"]
    );
    run(&mut db, &["SYSTEM START MERGES t"]);
    wait_for_mutations(&mut db, "t");
    assert_eq!(rows(&mut db, "SELECT count() FROM t"), ["0"]);
}

#[test]
fn every_sync_setting_waits_as_it_says() {
    // Each statement on a connection of its own, as a statement that waits holds its own.
    for (sql, waits) in [
        (
            "CHANGE TABLE t UPDATE v = 'u' WHERE k = 1 SETTINGS wait_for_mutations = 0",
            false,
        ),
        (
            "CHANGE TABLE t UPDATE v = 'u' WHERE k = 1 SETTINGS wait_for_mutations = 1",
            true,
        ),
        (
            "CHANGE TABLE t UPDATE v = 'u' WHERE k = 1 SETTINGS wait_for_mutations = 2",
            true,
        ),
        ("CHANGE TABLE t UPDATE v = 'u' WHERE k = 1", false),
        (
            "DELETE FROM t WHERE k = 1 SETTINGS wait_for_deletes = 0",
            false,
        ),
        (
            "DELETE FROM t WHERE k = 1 SETTINGS wait_for_deletes = 1",
            true,
        ),
        (
            "DELETE FROM t WHERE k = 1 SETTINGS wait_for_deletes = 2",
            true,
        ),
        ("DELETE FROM t WHERE k = 1", true),
        (
            "CHANGE TABLE t MODIFY COLUMN x String SETTINGS wait_for_alter = 0",
            false,
        ),
        (
            "CHANGE TABLE t MODIFY COLUMN x String SETTINGS wait_for_alter = 1",
            true,
        ),
        (
            "CHANGE TABLE t MODIFY COLUMN x String SETTINGS wait_for_alter = 2",
            true,
        ),
        ("CHANGE TABLE t DROP COLUMN x", true),
        ("CHANGE TABLE t RENAME COLUMN x TO y", true),
    ] {
        let dir = Dir::new();
        let mut db = dir.open();
        run(
            &mut db,
            &[
                "CREATE TABLE t(k Int64, v String, x Int64) ENGINE = MergeColumns ORDER BY k",
                "SYSTEM STOP MERGES t",
                "INSERT INTO t VALUES (1, 'a', 1)",
            ],
        );
        let mut statement = Some(on_another_connection(&dir, sql));
        if waits {
            let pending = "SELECT count() FROM system.table_changes WHERE table_name = 't' AND is_complete = 0";
            wait_for(&format!("the mutation for {sql} to be submitted"), || {
                let submitted = rows(&mut db, pending) == ["1"];
                if !submitted && statement.as_ref().unwrap().is_finished() {
                    let result = statement.take().unwrap().join().unwrap();
                    panic!("{sql} exited before submitting its mutation: {result:?}");
                }
                submitted
            });
            std::thread::sleep(A_WHILE);
            assert!(
                !statement.as_ref().unwrap().is_finished(),
                "{sql} waits for its mutation"
            );
            run(&mut db, &["SYSTEM START MERGES t"]);
        }
        statement
            .unwrap()
            .join()
            .unwrap()
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        if waits {
            assert_eq!(
                rows(
                    &mut db,
                    "SELECT count() FROM system.table_changes WHERE table_name = 't' AND is_complete = 0"
                ),
                ["0"],
                "{sql}"
            );
        } else {
            assert_eq!(
                rows(
                    &mut db,
                    "SELECT count() FROM system.table_changes WHERE table_name = 't' AND is_complete = 0"
                ),
                ["1"],
                "{sql}"
            );
        }
    }
}

#[test]
fn a_row_written_after_a_mutation_is_not_touched_by_it() {
    let dir = Dir::new();
    let mut db = dir.open();
    stopped_table(&mut db);
    run(
        &mut db,
        &[
            "CHANGE TABLE t DELETE WHERE 1",
            "INSERT INTO t VALUES (9, 'new')",
            "SYSTEM START MERGES t",
        ],
    );
    wait_for_mutations(&mut db, "t");
    assert_eq!(rows(&mut db, "SELECT k, v FROM t"), ["9|new"]);
}

#[test]
fn kill_mutation_ends_a_wait_on_another_connection() {
    let dir = Dir::new();
    let mut db = dir.open();
    stopped_table(&mut db);
    let waiter = on_another_connection(
        &dir,
        "CHANGE TABLE t DELETE WHERE k = 1 SETTINGS wait_for_mutations = 2",
    );
    let pending =
        "SELECT mutation_id FROM system.table_changes WHERE table_name = 't' AND is_complete = 0";
    wait_for("the mutation to be submitted", || {
        rows(&mut db, pending).len() == 1
    });
    std::thread::sleep(A_WHILE);
    assert!(
        !waiter.is_finished(),
        "the statement waits for its mutation"
    );

    let preview = db
        .query("KILL MUTATION WHERE table_name = 't' TEST")
        .unwrap();
    assert_eq!(
        preview.columns,
        ["kill_status", "database", "table", "mutation_id", "command"]
    );
    assert_eq!(
        db.query("KILL MUTATION WHERE is_done = 0 TEST")
            .unwrap_err()
            .error_code(),
        ErrorCode::UnknownColumn
    );
    assert_eq!(
        rows(&mut db, "KILL MUTATION WHERE table_name = 't'"),
        ["waiting|default|t|mutation_3.txt|(DELETE WHERE k = 1)"]
    );
    let (code, message) = waiter.join().unwrap().unwrap_err();
    assert_eq!(
        (code, message.as_str()),
        (ErrorCode::Unfinished, "Mutation mutation_3.txt was killed")
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT count() FROM system.table_changes WHERE table_name = 't'"
        ),
        ["0"]
    );
    // The killed mutation left no file, and the rows as they were.
    assert_eq!(mutation_files(&dir.0), []);
    run(&mut db, &["SYSTEM START MERGES t"]);
    assert_eq!(rows(&mut db, "SELECT k FROM t ORDER BY k"), ["1", "2", "3"]);
}

#[test]
fn drop_table_ends_a_wait_on_another_connection() {
    let dir = Dir::new();
    let mut db = dir.open();
    stopped_table(&mut db);
    let waiter = on_another_connection(
        &dir,
        "CHANGE TABLE t DELETE WHERE k = 1 SETTINGS wait_for_mutations = 2",
    );
    let pending =
        "SELECT mutation_id FROM system.table_changes WHERE table_name = 't' AND is_complete = 0";
    wait_for("the mutation to be submitted", || {
        rows(&mut db, pending).len() == 1
    });
    // Waiting for a mutation holds no catalog lock.
    wait_for("the drop", || match db.execute("DROP TABLE t") {
        Ok(()) => true,
        Err(e) => panic!("DROP TABLE t: {e}"),
    });
    let (code, _) = waiter.join().unwrap().unwrap_err();
    assert_eq!(code, ErrorCode::UnknownTable);
}

#[test]
fn a_failed_mutation_holds_the_later_ones_until_it_is_killed() {
    let dir = Dir::new();
    let mut db = dir.open();
    run(
        &mut db,
        &[
            "CREATE TABLE t(k Int64, v String) ENGINE = MergeColumns ORDER BY k",
            "INSERT INTO t VALUES (1, 'a'), (2, 'b')",
        ],
    );
    let (code, message) = failure(
        &mut db,
        "CHANGE TABLE t DELETE WHERE CAST(v AS UInt8) > 1 SETTINGS wait_for_mutations = 2",
    );
    assert_eq!(code, ErrorCode::Unfinished);
    assert!(message.starts_with("Exception happened during execution of mutation 'mutation_2.txt' with part 'all_1_1_0' reason: '"), "{message}");
    assert!(
        message.ends_with(
            "In case of unretryable error, mutation can be killed with KILL MUTATION query"
        ),
        "{message}"
    );

    // The later one waits behind it, and says so.
    let (code, message) = failure(
        &mut db,
        "CHANGE TABLE t UPDATE v = 'z' WHERE k = 1 SETTINGS wait_for_mutations = 2",
    );
    assert_eq!(code, ErrorCode::Unfinished);
    assert!(
        message.starts_with("Exception happened during execution of mutation"),
        "{message}"
    );
    assert!(message.contains("'mutation_2.txt"), "{message}");
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
        ["1|a", "2|b"]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT count() FROM system.table_changes WHERE table_name = 't' AND is_complete = 0"
        ),
        ["2"]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT last_failed_part_name, last_error_name FROM system.table_changes WHERE mutation_id = 'mutation_2.txt'"
        ),
        ["all_1_1_0|CANNOT_PARSE_TEXT"]
    );

    run(
        &mut db,
        &["KILL MUTATION WHERE mutation_id = 'mutation_2.txt'"],
    );
    wait_for_mutations(&mut db, "t");
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
        ["1|z", "2|b"]
    );
}

#[test]
fn a_rename_waits_for_the_mutations_before_it() {
    let dir = Dir::new();
    let mut db = dir.open();
    stopped_table(&mut db);
    run(
        &mut db,
        &[
            "CHANGE TABLE t ADD COLUMN x Int64 DEFAULT 1",
            "CHANGE TABLE t UPDATE v = 'u' WHERE k = 1",
        ],
    );
    let waiter = on_another_connection(&dir, "CHANGE TABLE t RENAME COLUMN x TO y");
    std::thread::sleep(A_WHILE);
    assert!(
        !waiter.is_finished(),
        "the rename waits for the mutation before it"
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT column_name FROM system.column_catalog WHERE table_name = 't' ORDER BY ordinal"
        ),
        ["k", "v", "x"]
    );

    run(&mut db, &["SYSTEM START MERGES t"]);
    waiter.join().unwrap().unwrap();
    wait_for_mutations(&mut db, "t");
    assert_eq!(
        rows(&mut db, "SELECT k, v, y FROM t ORDER BY k"),
        ["1|u|1", "2|b|1", "3|c|1"]
    );
}

#[test]
fn a_rename_behind_a_failed_mutation_changes_nothing() {
    let dir = Dir::new();
    let mut db = dir.open();
    run(
        &mut db,
        &[
            "CREATE TABLE t(k Int64, v String, x Int64) ENGINE = MergeColumns ORDER BY k",
            "INSERT INTO t VALUES (1, 'a', 2)",
        ],
    );
    assert_eq!(
        failure(
            &mut db,
            "CHANGE TABLE t DELETE WHERE CAST(v AS UInt8) > 1 SETTINGS wait_for_mutations = 2"
        )
        .0,
        ErrorCode::Unfinished
    );
    assert_eq!(
        failure(&mut db, "CHANGE TABLE t RENAME COLUMN x TO y").0,
        ErrorCode::Unfinished
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT column_name FROM system.column_catalog WHERE table_name = 't' ORDER BY ordinal"
        ),
        ["k", "v", "x"]
    );
    run(
        &mut db,
        &[
            "KILL MUTATION WHERE table_name = 't'",
            "CHANGE TABLE t RENAME COLUMN x TO y",
        ],
    );
    assert_eq!(rows(&mut db, "SELECT k, y FROM t"), ["1|2"]);
}

#[test]
fn a_column_a_mutation_still_needs_stays() {
    let dir = Dir::new();
    let mut db = dir.open();
    stopped_table(&mut db);
    run(
        &mut db,
        &[
            "CHANGE TABLE t ADD COLUMN x Int64 DEFAULT 1",
            "CHANGE TABLE t UPDATE v = 'u' WHERE x = 1",
        ],
    );
    for sql in [
        "CHANGE TABLE t DROP COLUMN x",
        "CHANGE TABLE t DROP COLUMN v",
        "CHANGE TABLE t DROP COLUMN X",
        "CHANGE TABLE t DROP COLUMN V",
    ] {
        assert_eq!(
            failure(&mut db, sql).0,
            ErrorCode::DependentObjectsExist,
            "{sql}"
        );
    }
    run(&mut db, &["SYSTEM START MERGES t"]);
    wait_for_mutations(&mut db, "t");
    run(&mut db, &["CHANGE TABLE t DROP COLUMN x"]);
    assert_eq!(
        rows(&mut db, "SELECT * FROM t ORDER BY k"),
        ["1|u", "2|u", "3|u"]
    );
}

#[test]
fn column_commands_keep_the_stored_spelling_of_resolved_names() {
    let dir = Dir::new();
    let mut db = dir.open();
    run(
        &mut db,
        &[
            "CREATE TABLE t(k Int64, v UInt8, dropped Int64) ENGINE = MergeColumns ORDER BY k",
            "SYSTEM STOP MERGES t",
            "INSERT INTO t VALUES (1, 7, 9)",
            "CHANGE TABLE t MODIFY COLUMN V UInt16, DROP COLUMN DROPPED, ADD COLUMN dropped Int64 DEFAULT 4 SETTINGS wait_for_alter = 0",
        ],
    );
    // Before a part is changed, the dropped column must already read as the newly added one.
    assert_eq!(rows(&mut db, "SELECT k, v, dropped FROM t"), ["1|7|4"]);
    assert_eq!(
        rows(
            &mut db,
            "SELECT change_command FROM system.table_changes WHERE table_name = 't' ORDER BY change_command"
        ),
        ["(DROP COLUMN dropped)", "(MODIFY COLUMN `v` UInt16)"]
    );
    run(&mut db, &["SYSTEM START MERGES t"]);
    wait_for_mutations(&mut db, "t");
    run(&mut db, &["CHANGE TABLE t RENAME COLUMN V TO renamed"]);
    assert_eq!(
        rows(&mut db, "SELECT k, renamed, dropped FROM t"),
        ["1|7|4"]
    );
    drop(db);
    let mut db = dir.open();
    assert_eq!(
        rows(&mut db, "SELECT k, renamed, dropped FROM t"),
        ["1|7|4"]
    );
}

#[test]
fn a_rename_to_the_same_name_keeps_the_column() {
    for engine in ["MergeColumns ORDER BY k", "Memory"] {
        let dir = Dir::new();
        let mut db = dir.open();
        run(
            &mut db,
            &[
                &format!("CREATE TABLE t(k Int64, v Int64) ENGINE = {engine}"),
                "INSERT INTO t VALUES (1, 7)",
            ],
        );
        let (code, message) = failure(&mut db, "CHANGE TABLE t RENAME COLUMN v TO v");
        assert_eq!(code, ErrorCode::DuplicateColumn, "{engine}: {message}");
        assert_eq!(
            message,
            "Cannot rename to `v`: column with this name already exists."
        );
        assert_eq!(rows(&mut db, "SELECT k, v FROM t"), ["1|7"]);
    }
}

#[test]
fn a_restart_finishes_what_mutations_left() {
    let dir = Dir::new();
    {
        let mut db = dir.open();
        stopped_table(&mut db);
        run(
            &mut db,
            &[
                "CHANGE TABLE t ADD COLUMN d Int64 DEFAULT k * 10",
                "CHANGE TABLE t UPDATE v = 'u' WHERE d = 20",
                "CHANGE TABLE t DELETE WHERE k = 1",
                "DELETE FROM t WHERE k = 3 SETTINGS wait_for_deletes = 0",
                "CHANGE TABLE t ADD COLUMN x Int64",
                "CHANGE TABLE t DROP COLUMN x SETTINGS wait_for_alter = 0",
            ],
        );
        assert_eq!(
            rows(
                &mut db,
                "SELECT count() FROM system.table_changes WHERE table_name = 't' AND is_complete = 0"
            ),
            ["4"]
        );
    }
    // A stop does not outlive the process, so the pool takes up each from its file.
    let mut db = dir.open();
    assert_eq!(
        rows(
            &mut db,
            "SELECT mutation_id, change_command FROM system.table_changes WHERE table_name = 't' ORDER BY mutation_id"
        ),
        [
            "mutation_3.txt|(UPDATE v = 'u' WHERE d = 20)",
            "mutation_4.txt|(DELETE WHERE k = 1)",
            "mutation_5.txt|(UPDATE _row_exists = 0 WHERE k = 3)",
            "mutation_6.txt|(DROP COLUMN x)",
        ]
    );
    wait_for_mutations(&mut db, "t");
    assert_eq!(
        rows(&mut db, "SELECT k, v, d FROM t ORDER BY k"),
        ["2|u|20"]
    );
    assert_eq!(
        rows(
            &mut db,
            "SELECT data_part_name, row_count FROM system.data_parts WHERE is_active AND table_name = 't'"
        ),
        ["all_1_1_0_6|1", "all_2_2_0_6|1"]
    );
    // Done, and when is not known after a restart.
    assert_eq!(
        rows(
            &mut db,
            "SELECT count() FROM system.table_changes WHERE table_name = 't' AND is_complete = 1"
        ),
        ["4"]
    );
    // A merge after the restart computes the DEFAULT no part holds.
    run(&mut db, &["OPTIMIZE TABLE t FINAL"]);
    assert_eq!(
        rows(&mut db, "SELECT k, v, d FROM t ORDER BY k"),
        ["2|u|20"]
    );
}

#[test]
fn a_mutation_file_keeps_escaped_commands_and_the_session_database() {
    let dir = Dir::new();
    let mut db = dir.open();
    run(
        &mut db,
        &[
            "CREATE DATABASE tasks",
            "USE tasks",
            "CREATE TABLE t(k Int64, v String) ENGINE = MergeColumns ORDER BY k",
            "INSERT INTO t VALUES (1, 'a')",
            "CHANGE TABLE t UPDATE v = 'it''s' WHERE k = 1, DELETE WHERE v = 'q' SETTINGS wait_for_mutations = 2",
            "DELETE FROM t WHERE k = 2",
        ],
    );
    let files = mutation_files(&dir.0);
    let names: Vec<&str> = files.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, ["mutation_2.txt", "mutation_3.txt"]);
    let lines: Vec<&str> = files[0].1.lines().collect();
    assert_eq!(lines[0], "format version: 2");
    assert!(lines[1].starts_with("create time: "), "{}", lines[1]);
    assert_eq!(lines[2], "current database: tasks");
    assert_eq!(
        lines[3],
        "commands: (UPDATE v = \\'it\\\\\\'s\\' WHERE k = 1), (DELETE WHERE v = \\'q\\')"
    );
    assert_eq!(
        files[1].1.lines().nth(3),
        Some("commands: (UPDATE _row_exists = 0 WHERE k = 2)")
    );
}

#[test]
fn only_so_many_finished_mutations_are_kept() {
    let dir = Dir::new();
    let mut db = dir.open();
    run(
        &mut db,
        &[
            "CREATE TABLE t(k Int64, v String) ENGINE = MergeColumns ORDER BY k SETTINGS mutation_history_size = 2",
            "INSERT INTO t VALUES (1, 'a')",
        ],
    );
    for n in 0..5 {
        run(
            &mut db,
            &[&format!(
                "CHANGE TABLE t UPDATE v = '{n}' WHERE 1 SETTINGS wait_for_mutations = 2"
            )],
        );
    }
    wait_for("the old mutations to go", || {
        mutation_files(&dir.0).len() == 2
    });
    assert_eq!(
        rows(
            &mut db,
            "SELECT mutation_id, is_complete FROM system.table_changes WHERE table_name = 't' ORDER BY mutation_id"
        ),
        ["mutation_5.txt|1", "mutation_6.txt|1"]
    );
    assert_eq!(rows(&mut db, "SELECT v FROM t"), ["4"]);
}

#[test]
fn a_generated_column_follows_what_it_reads() {
    let dir = Dir::new();
    let mut db = dir.open();
    run(
        &mut db,
        &[
            "CREATE TABLE d(k Int64, a Int64, f Int64 REALIZED (a * 2), g Int64 DEFAULT a + 1, l Int64 ALIAS (a + 1)) ENGINE = MergeColumns ORDER BY k",
            "INSERT INTO d (k, a) VALUES (1, 10), (2, 11)",
            "CHANGE TABLE d UPDATE a = 20 WHERE k = 1 SETTINGS wait_for_mutations = 2",
        ],
    );
    assert_eq!(
        rows(&mut db, "SELECT k, a, f, g, l FROM d ORDER BY k"),
        ["1|20|40|11|21", "2|11|22|12|12"]
    );
    for (sql, code, message) in [
        (
            "CHANGE TABLE d UPDATE k = 5 WHERE 1",
            ErrorCode::CannotUpdateColumn,
            "Cannot UPDATE key column `k`",
        ),
        (
            "CHANGE TABLE d UPDATE f = 5 WHERE 1",
            ErrorCode::CannotUpdateColumn,
            "Cannot UPDATE materialized column `f`",
        ),
        (
            "CHANGE TABLE d UPDATE l = 5 WHERE 1",
            ErrorCode::UnknownColumn,
            "There is no column `l` in table",
        ),
    ] {
        let (got, text) = failure(&mut db, sql);
        assert_eq!(got, code, "{sql}: {text}");
        assert!(text.starts_with(message), "{sql}: {text}");
    }
    // The REALIZED column is stored, so it stays true through a merge.
    run(&mut db, &["OPTIMIZE TABLE d FINAL"]);
    assert_eq!(
        rows(&mut db, "SELECT k, a, f, g, l FROM d ORDER BY k"),
        ["1|20|40|11|21", "2|11|22|12|12"]
    );
}

#[test]
fn a_mutation_cannot_change_a_materialized_sorting_keys_dependencies() {
    let dir = Dir::new();
    let mut db = dir.open();
    for (table, columns, key) in [
        ("direct", "k Int64 REALIZED (a * 2)", 2),
        (
            "transitive",
            "d Int64 REALIZED (a * 2), k Int64 REALIZED (d + 1)",
            3,
        ),
    ] {
        run(
            &mut db,
            &[
                &format!(
                    "CREATE TABLE {table}(a Int64, n Int64, {columns}) ENGINE = MergeColumns ORDER BY k"
                ),
                &format!("INSERT INTO {table}(a, n) VALUES (1, 7), (2, 9)"),
            ],
        );
        let sql = format!("CHANGE TABLE {table} UPDATE a = 10 WHERE 1");
        let (code, message) = failure(&mut db, &sql);
        assert_eq!(code, ErrorCode::CannotUpdateColumn, "{sql}: {message}");
        assert!(
            message.contains("`a`") && message.contains("`k`"),
            "{message}"
        );
        let expected = [format!("1|7|{key}"), format!("2|9|{}", key + 2)];
        assert_eq!(
            rows(&mut db, &format!("SELECT a, n, k FROM {table} ORDER BY k")),
            expected
        );
        assert_eq!(
            rows(
                &mut db,
                &format!("SELECT count() FROM system.table_changes WHERE table_name = '{table}'")
            ),
            ["0"]
        );
        run(
            &mut db,
            &[
                &format!(
                    "CHANGE TABLE {table} UPDATE n = n + 1 WHERE k = {key} SETTINGS wait_for_mutations = 2"
                ),
                &format!("OPTIMIZE TABLE {table} FINAL"),
            ],
        );
        assert_eq!(
            rows(
                &mut db,
                &format!("SELECT a, n, k FROM {table} WHERE k = {key}")
            ),
            [format!("1|8|{key}")]
        );
    }
}

#[test]
fn show_create_table_gives_the_definition_after_every_change() {
    let dir = Dir::new();
    let mut db = dir.open();
    run(
        &mut db,
        &[
            "CREATE TABLE t(k Int64, v String, w Int64) ENGINE = MergeColumns ORDER BY k",
            "CHANGE TABLE t ADD COLUMN a Int64 DEFAULT k + 1 AFTER k, ADD COLUMN b String FIRST",
            "CHANGE TABLE t RENAME COLUMN w TO w2, MODIFY COLUMN v Int64 DEFAULT 3",
            "CHANGE TABLE t DROP COLUMN b",
        ],
    );
    let shown = rows(&mut db, "SHOW CREATE TABLE t").join("");
    assert_eq!(
        shown,
        "CREATE TABLE default.t\n(\n    `k` Int64,\n    `a` Int64 DEFAULT k + 1,\n    `v` Int64 DEFAULT 3,\n    `w2` Int64\n)\nENGINE = MergeColumns\nORDER BY k\nSETTINGS index_step = 8192"
    );
    drop(db);
    let mut db = dir.open();
    assert_eq!(rows(&mut db, "SHOW CREATE TABLE t").join(""), shown);
}

fn active_part_has_patch(dir: &Dir, db: &mut Box<dyn Engine>, table: &str) -> bool {
    use coordinator_files::{DatabaseDir, FileStore};
    let part = rows(
        db,
        &format!(
            "SELECT part_directory FROM system.data_parts WHERE table_name = '{table}' AND is_active"
        ),
    );
    assert_eq!(part.len(), 1);
    let root = std::fs::canonicalize(&dir.0).expect("canonical db root");
    let full = PathBuf::from(&part[0]);
    let rel = full
        .strip_prefix(&root)
        .expect("part directory inside database root")
        .to_string_lossy()
        .trim_end_matches('/')
        .to_owned();
    DatabaseDir::open(&dir.0)
        .expect("open container")
        .exists(&format!("{rel}/patch"))
        .unwrap_or(false)
}

#[test]
fn lightweight_update_patches_reads_restarts_and_merges() {
    let dir = Dir::new();
    let mut db = dir.open();
    run(
        &mut db,
        &[
            "CREATE TABLE t(k Int64, v String, n Int64) ENGINE = MergeColumns ORDER BY k",
            "INSERT INTO t VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)",
            "UPDATE t SET v = 'x', n = n + 1 WHERE k = 2",
        ],
    );
    assert!(active_part_has_patch(&dir, &mut db, "t"));
    assert_eq!(
        rows(&mut db, "SELECT k, v, n FROM t ORDER BY k"),
        ["1|a|10", "2|x|21", "3|c|30"]
    );
    run(
        &mut db,
        &[
            "UPDATE t SET v = concat(v, 'y') WHERE k = 2",
            "UPDATE t SET n = 40 WHERE k >= 2",
            "DELETE FROM t WHERE k = 1",
            "UPDATE t SET v = 'z' WHERE 1",
        ],
    );
    assert_eq!(
        rows(&mut db, "SELECT k, v, n FROM t ORDER BY k"),
        ["2|z|40", "3|z|40"]
    );
    drop(db);
    let mut db = dir.open();
    assert_eq!(
        rows(&mut db, "SELECT k, v, n FROM t ORDER BY k"),
        ["2|z|40", "3|z|40"]
    );
    run(&mut db, &["OPTIMIZE TABLE t FINAL"]);
    assert_eq!(
        rows(&mut db, "SELECT k, v, n FROM t ORDER BY k"),
        ["2|z|40", "3|z|40"]
    );
    assert!(!active_part_has_patch(&dir, &mut db, "t"));
}

#[test]
fn lightweight_update_survives_heavy_and_column_mutations() {
    let dir = Dir::new();
    let mut db = dir.open();
    run(
        &mut db,
        &[
            "CREATE TABLE t(k Int64, v String) ENGINE = MergeColumns ORDER BY k",
            "INSERT INTO t VALUES (1, 'a'), (2, 'b')",
            "UPDATE t SET v = 'patch' WHERE k = 1",
            "CHANGE TABLE t UPDATE v = 'heavy' WHERE k = 2 SETTINGS wait_for_mutations = 2",
            "CHANGE TABLE t RENAME COLUMN v TO value SETTINGS wait_for_mutations = 2",
        ],
    );
    assert_eq!(
        rows(&mut db, "SELECT k, value FROM t ORDER BY k"),
        ["1|patch", "2|heavy"]
    );
    run(
        &mut db,
        &["CHANGE TABLE t MODIFY COLUMN value FixedString(5) SETTINGS wait_for_mutations = 2"],
    );
    assert_eq!(
        rows(&mut db, "SELECT k, value FROM t ORDER BY k"),
        ["1|patch", "2|heavy"]
    );
    run(
        &mut db,
        &[
            "CHANGE TABLE t ADD COLUMN n Int64 DEFAULT 7 SETTINGS wait_for_mutations = 2",
            "UPDATE t SET n = 9 WHERE k = 1",
            "CHANGE TABLE t DROP COLUMN value SETTINGS wait_for_mutations = 2",
        ],
    );
    assert_eq!(
        rows(&mut db, "SELECT k, n FROM t ORDER BY k"),
        ["1|9", "2|7"]
    );
}

#[test]
fn lightweight_update_materializes_a_column_missing_from_an_old_part() {
    let dir = Dir::new();
    let mut db = dir.open();
    run(
        &mut db,
        &[
            "CREATE TABLE t(k Int64) ENGINE = MergeColumns ORDER BY k",
            "INSERT INTO t VALUES (1), (2)",
        ],
    );
    run(
        &mut db,
        &["CHANGE TABLE t ADD COLUMN v Int64 DEFAULT 5 SETTINGS wait_for_mutations = 2"],
    );
    run(&mut db, &["UPDATE t SET v = 8 WHERE k = 1"]);
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
        ["1|8", "2|5"]
    );
}

#[test]
fn lightweight_update_rewrites_column_after_killed_modify_mutation() {
    let dir = Dir::new();
    let mut db = dir.open();
    run(
        &mut db,
        &[
            "CREATE TABLE t(k Int64, v Int32) ENGINE = MergeColumns ORDER BY k",
            "INSERT INTO t VALUES (1, 10), (2, 20)",
            "SYSTEM STOP MERGES t",
            "CHANGE TABLE t MODIFY COLUMN v Int64 SETTINGS wait_for_alter = 0",
            "KILL MUTATION WHERE table_name = 't'",
            "SYSTEM START MERGES t",
            "UPDATE t SET v = 5000000000 WHERE k = 1",
        ],
    );
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
        ["1|5000000000", "2|20"]
    );
}

#[test]
fn modify_column_type_on_ttl_expired_column_succeeds() {
    let dir = Dir::new();
    let mut db = dir.open();
    run(
        &mut db,
        &[
            "CREATE TABLE t(k Int64, ts DateTime, s String TTL ts + INTERVAL 1 DAY) \
             ENGINE = MergeColumns ORDER BY k",
            "INSERT INTO t VALUES (1, '2020-01-01 00:00:00', 'abc'), \
             (2, '2020-01-01 00:00:00', 'def')",
            "CHANGE TABLE t REALIZE TTL SETTINGS wait_for_mutations = 2",
            "CHANGE TABLE t MODIFY COLUMN s Int64 SETTINGS wait_for_mutations = 2",
        ],
    );
    assert_eq!(
        rows(&mut db, "SELECT k, s FROM t ORDER BY k"),
        ["1|0", "2|0"]
    );
}

#[test]
fn memory_supports_lightweight_update_and_delete_across_restarts_and_constraints() {
    let dir = Dir::new();
    {
        let mut db = dir.open();
        run(
            &mut db,
            &[
                "CREATE TABLE parents(id Int64, label String, UNIQUE (id)) ENGINE = Memory",
                "CREATE TABLE children(\
                    id Int64, \
                    parent_id Int64, \
                    FOREIGN KEY (parent_id) REFERENCES parents(id) ON DELETE CASCADE ON UPDATE CASCADE\
                ) ENGINE = Memory",
                "INSERT INTO parents VALUES (1, 'one'), (2, 'two'), (3, 'three')",
                "INSERT INTO children VALUES (10, 1), (20, 2)",
                "UPDATE parents SET id = 11, label = 'eleven' WHERE id = 1",
                "DELETE FROM parents WHERE id = 2",
            ],
        );
        let (code, _) = failure(&mut db, "UPDATE parents SET id = 11 WHERE id = 3");
        assert_eq!(code, ErrorCode::UniqueViolation);
        assert_eq!(
            rows(&mut db, "SELECT id, label FROM parents ORDER BY id"),
            ["3|three", "11|eleven"]
        );
        assert_eq!(
            rows(&mut db, "SELECT id, parent_id FROM children ORDER BY id"),
            ["10|11"]
        );
    }
    let mut reopened = dir.open();
    assert_eq!(
        rows(&mut reopened, "SELECT id, label FROM parents ORDER BY id"),
        ["3|three", "11|eleven"]
    );
    assert_eq!(
        rows(
            &mut reopened,
            "SELECT id, parent_id FROM children ORDER BY id"
        ),
        ["10|11"]
    );
}

#[test]
fn truncate_preserves_the_table_and_its_future_inserts() {
    for engine in ["MergeColumns", "Memory"] {
        let dir = Dir::new();
        let mut db = dir.open();
        let key = if engine == "MergeColumns" {
            " ORDER BY k"
        } else {
            ""
        };
        run(
            &mut db,
            &[&format!(
                "CREATE TABLE t(k Int64, v String) ENGINE = {engine}{key}"
            )],
        );
        let definition = rows(&mut db, "SHOW CREATE TABLE t");
        run(
            &mut db,
            &[
                "INSERT INTO t VALUES (1, 'a'), (2, 'b')",
                "TRUNCATE TABLE t SYNC",
            ],
        );
        assert_eq!(rows(&mut db, "SELECT count() FROM t"), ["0"]);
        assert_eq!(rows(&mut db, "SHOW CREATE TABLE t"), definition);
        run(&mut db, &["INSERT INTO t VALUES (3, 'c')"]);
        assert_eq!(rows(&mut db, "SELECT k, v FROM t"), ["3|c"]);
        run(&mut db, &["TRUNCATE TABLE t"]);
        drop(db);
        let mut db = dir.open();
        assert_eq!(rows(&mut db, "SELECT count() FROM t"), ["0"]);
        run(
            &mut db,
            &["TRUNCATE TABLE IF EXISTS missing", "TRUNCATE TABLE t"],
        );
        assert_eq!(rows(&mut db, "SELECT count() FROM t"), ["0"]);
    }
}

#[test]
fn a_restart_keeps_a_pending_update_lightweight() {
    let dir = Dir::new();
    let mut db = dir.open();
    stopped_table(&mut db);
    let statement = on_another_connection(&dir, "UPDATE t SET v = 'patched' WHERE k = 2");
    wait_for("the lightweight update to be submitted", || {
        rows(
            &mut db,
            "SELECT count() FROM system.table_changes WHERE table_name = 't' AND is_complete = 0",
        ) == ["1"]
    });
    drop(db);
    let mut db = dir.open();
    run(&mut db, &["SYSTEM START MERGES t"]);
    wait_for_mutations(&mut db, "t");
    statement.join().unwrap().unwrap();
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
        ["1|a", "2|patched", "3|c"]
    );
    let commands = rows(
        &mut db,
        "SELECT change_command FROM system.table_changes WHERE table_name = 't'",
    );
    assert!(
        commands
            .iter()
            .all(|command| command.contains("LIGHTWEIGHT UPDATE"))
    );
}
