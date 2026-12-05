/*!
 * `MergeColumns` survives a crash at every step of a write. For each step an `INSERT`, a
 * merge (`OPTIMIZE TABLE`, and a background merge on the maintenance pool), and a mutation
 * (`DELETE FROM`, `CHANGE TABLE ... UPDATE`, `... DROP COLUMN`) take (a merge started, a granule
 * of it written, a part written under its temporary name and synced, the removed rows written,
 * a part renamed, the renames synced, the parts published) a child process (this test binary,
 * running [`crash_child`]) opens the database with an observer that aborts the process at that
 * step. The parent then reopens the database. The directory is the state: a part is committed
 * once its rename is done, so the rows must be those of the parts renamed by then, the active
 * parts exactly those, and the directory must hold them and the parts they replaced, with no
 * temporary directory left. A mutation's file is committed before its first part, so the reopen
 * finishes the mutation, whichever step the crash came at.
 *
 * An abort loses no write the operating system has accepted, so these tests check what
 * loading does with what a crash leaves. What a power loss leaves (a part cut short, which
 * `sync_on_insert = 0` allows) is checked at the loading itself, by the tests of
 * `coordinator_storage_mergecolumns::parts`.
 */

mod test_paths;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use coordinator_engine::{Engine, EngineRegistry};
use coordinator_storage_mergecolumns::{MergeColumnsEngine, Observer, Point, Work};
use coordinator_types::Value;

/** The environment variable that names the database a child opens. */
const DIR_VAR: &str = "COORDINATOR_CRASH_DIR";
/** The environment variable that names the step a child aborts at. */
const POINT_VAR: &str = "COORDINATOR_CRASH_POINT";
/**
 * The environment variable that names the work a child does: `insert`, `merge`, `delete`,
 * `update`, `delete_again` (a removal from a part that has a mask already), `delete_both` (a
 * removal from two parts), `cleanup` (a merge and the removal of the parts it replaced, by the
 * maintenance pool), or `background` (the merge the open plans, run and published by the
 * maintenance pool).
 */
const WORK_VAR: &str = "COORDINATOR_CRASH_WORK";

/** Aborts the process when a write of table `t` reaches its step. */
struct AbortAt(Point);

impl Observer for AbortAt {
    fn reached(&self, table: &str, point: Point) {
        if table == "t" && point == self.0 {
            std::process::abort();
        }
    }
}

/** The step named `name`. */
fn point(name: &str) -> Point {
    match name {
        "merge_started" => Point::MergeStarted,
        "merge_granule" => Point::MergeGranuleWritten,
        "insert_written" => Point::PartWritten(Work::Insert),
        "insert_synced" => Point::PartSynced(Work::Insert),
        "merge_written" => Point::PartWritten(Work::Merge),
        "mask_written" => Point::MaskWritten,
        "insert_renamed" => Point::PartRenamed(Work::Insert),
        "merge_renamed" => Point::PartRenamed(Work::Merge),
        "mutation_written" => Point::PartWritten(Work::Mutation),
        "mutation_renamed" => Point::PartRenamed(Work::Mutation),
        "column_prepared" => Point::ColumnMutationPrepared,
        "column_catalog_committed" => Point::ColumnMutationCatalogCommitted,
        "synced" => Point::Synced,
        "published" => Point::PartsPublished,
        "removing" => Point::PartRemoving,
        other => panic!("no step {other}"),
    }
}

/**
 * The child: does the work its environment names and aborts at the step it names. Run
 * without the environment (as part of the suite), it does nothing.
 */
#[test]
fn crash_child() {
    let (Ok(dir), Ok(at), Ok(work)) = (
        std::env::var(DIR_VAR),
        std::env::var(POINT_VAR),
        std::env::var(WORK_VAR),
    ) else {
        return;
    };
    let mut registry = EngineRegistry::new();
    registry
        .register(Arc::new(MergeColumnsEngine::with_observer(Arc::new(
            AbortAt(point(&at)),
        ))))
        .expect("one MergeColumns engine");
    let mut db =
        coordinator_engine::open_with(Path::new(&dir), Arc::new(registry)).expect("open on disk");
    if work == "background" {
        // The open planned a merge of the table's parts: the pool runs it and publishes it,
        // and the observer aborts the process on the way.
        std::thread::sleep(Duration::from_secs(60));
        return;
    }
    if work == "cleanup" {
        db.execute("OPTIMIZE TABLE t FINAL").expect("merge");
        std::thread::sleep(Duration::from_secs(60));
        return;
    }
    let sql = match work.as_str() {
        "insert" => "INSERT INTO t VALUES (10, 'j'), (0, 'z')",
        "delete" => "DELETE FROM t WHERE k = 2",
        "update" => "CHANGE TABLE t UPDATE v = 'u' WHERE k = 1 SETTINGS wait_for_mutations = 2",
        "drop" => "CHANGE TABLE t DROP COLUMN v",
        "rename" => "CHANGE TABLE t RENAME COLUMN v TO w",
        "modify" => "CHANGE TABLE t MODIFY COLUMN v FixedString(2)",
        "drop_add" => "CHANGE TABLE t DROP COLUMN v, ADD COLUMN v String",
        "delete_again" => "DELETE FROM t WHERE k = 6",
        "delete_both" => "DELETE FROM t WHERE k IN (2, 3)",
        _ => "OPTIMIZE TABLE t FINAL",
    };
    db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    // The step was not reached: the parent sees a normal exit and fails.
}

/** A new, empty directory for a database on disk, removed by [`Dir`]'s drop. */
struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "coordinator_mergecolumns_crash_{}_{n}",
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

/** The rows of `sql`, each value rendered and the values joined by `|`. */
fn rows(db: &mut Box<dyn Engine>, sql: &str) -> Vec<String> {
    let result = db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let render = |value: &Value| match value {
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

/** The entries of the one table's directory of the database in `dir`, sorted. */
fn table_entries(dir: &Dir) -> Vec<String> {
    let tables: Vec<PathBuf> = test_paths::table_directories(&dir.0);
    assert_eq!(tables.len(), 1, "{tables:?}");
    let mut names: Vec<String> = std::fs::read_dir(&tables[0])
        .expect("table")
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/** The names of table `t`'s active parts, sorted. */
fn active_parts(db: &mut Box<dyn Engine>) -> Vec<String> {
    rows(
        db,
        "SELECT data_part_name FROM system.data_parts WHERE table_name = 't' AND is_active ORDER BY data_part_name",
    )
}

/** The names of all of table `t`'s parts, the replaced ones too, sorted. */
fn all_parts(db: &mut Box<dyn Engine>) -> Vec<String> {
    rows(
        db,
        "SELECT data_part_name FROM system.data_parts WHERE table_name = 't' ORDER BY data_part_name",
    )
}

/**
 * Make the database: `t` with two committed parts and then the statements of `setup`, then
 * run the child that does `work` and aborts at `at`, and return the reopened database.
 */
fn crash(dir: &Dir, setup: &[&str], work: &str, at: &str) -> Box<dyn Engine> {
    run_crash(dir, setup, work, at);
    coordinator_engine::open(&dir.0).expect("reopen after the crash")
}

/**
 * Make the database as [`crash`] does and run the child that does `work` and aborts at
 * `at`. Two parts are fewer than a background merge takes, so only `work` merges.
 */
fn run_crash(dir: &Dir, setup: &[&str], work: &str, at: &str) {
    let mut db = coordinator_engine::open(&dir.0).expect("open on disk");
    let base = [
        "CREATE TABLE t(k Int64, v String) ENGINE = MergeColumns ORDER BY k",
        "INSERT INTO t VALUES (2, 'b'), (1, 'a')",
        "INSERT INTO t VALUES (3, 'c')",
    ];
    for sql in base.iter().chain(setup) {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    drop(db);
    let status = Command::new(std::env::current_exe().expect("the test binary"))
        .args(["--exact", "crash_child", "--nocapture", "--test-threads=1"])
        .env(DIR_VAR, &dir.0)
        .env(POINT_VAR, at)
        .env(WORK_VAR, work)
        .status()
        .expect("run the child");
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(
            status.signal(),
            Some(6),
            "{work} at {at}: the child aborts at the step, not {status}"
        );
    }
    #[cfg(not(unix))]
    assert!(
        !status.success(),
        "{work} at {at}: the child aborts at the step"
    );
}

#[test]
fn an_insert_that_crashes_keeps_exactly_the_committed_rows() {
    let before = ["1|a", "2|b", "3|c"];
    let after = ["0|z", "1|a", "2|b", "3|c", "10|j"];
    let steps = [
        ("insert_written", false),
        ("insert_synced", false),
        ("insert_renamed", true),
        ("synced", true),
        ("published", true),
    ];
    for (at, committed) in steps {
        let dir = Dir::new();
        let mut db = crash(&dir, &[], "insert", at);
        let want: &[&str] = if committed { &after } else { &before };
        assert_eq!(
            rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
            want,
            "insert at {at}"
        );
        let parts: &[&str] = if committed {
            &["all_1_1_0", "all_2_2_0", "all_3_3_0"]
        } else {
            &["all_1_1_0", "all_2_2_0"]
        };
        assert_eq!(active_parts(&mut db), parts, "insert at {at}");
        assert_eq!(
            table_entries(&dir),
            parts,
            "insert at {at}: the directory holds the committed parts only"
        );
        // The table goes on: a new part takes the next block number.
        db.execute("INSERT INTO t VALUES (4, 'd')")
            .expect("insert after recovery");
        assert_eq!(
            rows(&mut db, "SELECT count() FROM t"),
            [(want.len() + 1).to_string()],
            "insert at {at}"
        );
        let next = format!("all_{0}_{0}_0", parts.len() + 1);
        assert_eq!(active_parts(&mut db).last(), Some(&next), "insert at {at}");
    }
}

#[test]
fn a_merge_that_crashes_keeps_the_rows_and_one_set_of_parts() {
    let inputs = ["all_1_1_0", "all_2_2_0"];
    let steps = [
        ("merge_written", false),
        ("merge_renamed", true),
        ("synced", true),
        ("published", true),
    ];
    for (at, committed) in steps {
        let dir = Dir::new();
        let mut db = crash(&dir, &[], "merge", at);
        assert_eq!(
            rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
            ["1|a", "2|b", "3|c"],
            "merge at {at}"
        );
        let active: &[&str] = if committed { &["all_1_2_1"] } else { &inputs };
        assert_eq!(active_parts(&mut db), active, "merge at {at}");
        // A merge that is committed leaves its inputs, outdated, for the cleanup to remove.
        let entries: &[&str] = if committed {
            &["all_1_1_0", "all_1_2_1", "all_2_2_0"]
        } else {
            &inputs
        };
        assert_eq!(all_parts(&mut db), entries, "merge at {at}");
        assert_eq!(
            table_entries(&dir),
            entries,
            "merge at {at}: the directory holds the committed parts and their inputs"
        );
    }
}

/**
 * A part that a crash left outdated goes like any other: the database reloads it as outdated
 * and removes it once its lifetime has passed.
 */
#[test]
fn the_inputs_of_a_merge_that_crashed_are_removed_after_the_reopen() {
    let dir = Dir::new();
    let mut db = crash(
        &dir,
        &["CHANGE TABLE t MODIFY SETTING old_parts_retention = 0"],
        "merge",
        "merge_renamed",
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    while table_entries(&dir) != ["all_1_2_1"] {
        assert!(
            Instant::now() < deadline,
            "the reopen removes the inputs: {:?}",
            table_entries(&dir)
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(all_parts(&mut db), ["all_1_2_1"]);
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
        ["1|a", "2|b", "3|c"]
    );
}

/** The steps come in the same order with every sync on, and leave the table the same way. */
#[test]
fn a_write_that_crashes_with_every_fsync_on_leaves_the_same_table() {
    let setup = ["CHANGE TABLE t MODIFY SETTING sync_on_insert = 1, sync_on_rename = 1"];
    let before = ["1|a", "2|b", "3|c"];
    let after = ["0|z", "1|a", "2|b", "3|c", "10|j"];
    for (at, committed) in [
        ("insert_written", false),
        ("insert_synced", false),
        ("insert_renamed", true),
        ("synced", true),
        ("published", true),
    ] {
        let dir = Dir::new();
        let mut db = crash(&dir, &setup, "insert", at);
        let want: &[&str] = if committed { &after } else { &before };
        assert_eq!(
            rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
            want,
            "insert at {at}"
        );
    }
    for (at, committed) in [
        ("merge_written", false),
        ("merge_renamed", true),
        ("synced", true),
        ("published", true),
    ] {
        let dir = Dir::new();
        let mut db = crash(&dir, &setup, "merge", at);
        assert_eq!(
            rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
            before,
            "merge at {at}"
        );
        let active: &[&str] = if committed {
            &["all_1_2_1"]
        } else {
            &["all_1_1_0", "all_2_2_0"]
        };
        assert_eq!(active_parts(&mut db), active, "merge at {at}");
    }
}

/**
 * Holds every merge of table `t` at its start until it is released: after the reopen, the
 * database plans a merge of its own of the parts recovery left, and it waits while the
 * test looks at them.
 */
#[derive(Default)]
struct Hold {
    /** Whether a merge waits (`.0`), and whether it may go on (`.1`). */
    state: Mutex<(bool, bool)>,
    changed: Condvar,
}

impl Hold {
    fn release(&self) {
        self.state.lock().unwrap().1 = true;
        self.changed.notify_all();
    }
}

impl Observer for Hold {
    fn reached(&self, table: &str, point: Point) {
        if table != "t" || point != Point::MergeStarted {
            return;
        }
        let mut state = self.state.lock().unwrap();
        state.0 = true;
        self.changed.notify_all();
        while !state.1 {
            state = self.changed.wait(state).unwrap();
        }
    }
}

/** Releases its [`Hold`] when dropped, so a failed assertion does not leave a merge waiting. */
struct Released(Arc<Hold>);

impl Drop for Released {
    fn drop(&mut self) {
        self.0.release();
    }
}

#[test]
fn a_background_merge_that_crashes_keeps_the_rows_and_one_set_of_parts() {
    // Six parts, which the open of the child merges in the background. Of five, the first
    // (two rows) would be too large beside the others for any range to be balanced.
    let setup = [
        "SYSTEM STOP MERGES t",
        "INSERT INTO t VALUES (4, 'd')",
        "INSERT INTO t VALUES (5, 'e')",
        "INSERT INTO t VALUES (6, 'f')",
        "INSERT INTO t VALUES (7, 'g')",
    ];
    let all = ["1|a", "2|b", "3|c", "4|d", "5|e", "6|f", "7|g"];
    let inputs = [
        "all_1_1_0",
        "all_2_2_0",
        "all_3_3_0",
        "all_4_4_0",
        "all_5_5_0",
        "all_6_6_0",
    ];
    let steps = [
        ("merge_started", false),
        ("merge_granule", false),
        ("merge_written", false),
        ("merge_renamed", true),
        ("synced", true),
        ("published", true),
    ];
    let merged = ["all_1_6_1"];
    let with_inputs = [
        "all_1_1_0",
        "all_1_6_1",
        "all_2_2_0",
        "all_3_3_0",
        "all_4_4_0",
        "all_5_5_0",
        "all_6_6_0",
    ];
    for (at, committed) in steps {
        let dir = Dir::new();
        run_crash(&dir, &setup, "background", at);
        let hold = Arc::new(Hold::default());
        let mut registry = EngineRegistry::new();
        registry
            .register(Arc::new(MergeColumnsEngine::with_observer(
                Arc::clone(&hold) as Arc<dyn Observer>,
            )))
            .expect("one MergeColumns engine");
        let mut db = coordinator_engine::open_with(&dir.0, Arc::new(registry))
            .expect("reopen after the crash");
        let release = Released(Arc::clone(&hold));
        assert_eq!(
            rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
            all,
            "background at {at}"
        );
        let active: &[&str] = if committed { &merged } else { &inputs };
        assert_eq!(active_parts(&mut db), active, "background at {at}");
        let entries: &[&str] = if committed { &with_inputs } else { &inputs };
        assert_eq!(
            table_entries(&dir),
            entries,
            "background at {at}: the directory holds the committed parts and their inputs"
        );
        // The table goes on: the merge the reopen planned goes through.
        drop(release);
        let deadline = Instant::now() + Duration::from_secs(60);
        while active_parts(&mut db) != merged {
            assert!(
                Instant::now() < deadline,
                "background at {at}: the reopen merges the parts: {:?}",
                active_parts(&mut db)
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(
            rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
            all,
            "background at {at}"
        );
    }
}

/** Wait until the mutations of table `t` are done. */
fn wait_for_mutations(db: &mut Box<dyn Engine>) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let left = rows(
            db,
            "SELECT count() FROM system.table_changes WHERE table_name = 't' AND NOT is_complete",
        );
        if left == ["0"] {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the mutation finishes after the restart"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

/**
 * The child did `work` and aborted at each of `steps`: the reopen finishes the mutation, so the
 * rows and the active parts are the same whichever step it was, and nothing temporary stays.
 */
fn check_mutation(
    work: &str,
    setup: &[&str],
    steps: &[&str],
    sql: &str,
    expected: &[&str],
    active: &[&str],
) {
    for at in steps {
        let dir = crash_dir(work, setup, at);
        let mut db = coordinator_engine::open(&dir.0).expect("reopen after the crash");
        wait_for_mutations(&mut db);
        assert_eq!(rows(&mut db, sql), expected, "{work} at {at}");
        assert_eq!(active_parts(&mut db), active, "{work} at {at}");
        let entries = table_entries(&dir);
        assert!(
            !entries.iter().any(|e| e.starts_with("tmp_")),
            "{work} at {at}: {entries:?}"
        );
    }
}

#[test]
fn a_delete_that_crashes_finishes_after_the_restart() {
    let steps = [
        "mask_written",
        "mutation_written",
        "mutation_renamed",
        "synced",
        "published",
    ];
    check_mutation(
        "delete",
        &[],
        &steps,
        "SELECT k, v FROM t ORDER BY k",
        &["1|a", "3|c"],
        &["all_1_1_0_3", "all_2_2_0_3"],
    );
}

/**
 * A `DELETE` of rows of two parts writes a version of each: a crash between them leaves the first
 * part's version in force, and the reopen writes the other's.
 */
#[test]
fn a_delete_of_two_parts_that_crashes_between_them_finishes_the_other() {
    let steps = ["mask_written", "mutation_renamed"];
    check_mutation(
        "delete_both",
        &[],
        &steps,
        "SELECT k, v FROM t ORDER BY k",
        &["1|a"],
        &["all_1_1_0_3", "all_2_2_0_3"],
    );
}

#[test]
fn an_update_that_crashes_finishes_after_the_restart() {
    let steps = [
        "mutation_written",
        "mutation_renamed",
        "synced",
        "published",
    ];
    let expected = ["1|u", "2|b", "3|c"];
    check_mutation(
        "update",
        &[],
        &steps,
        "SELECT k, v FROM t ORDER BY k",
        &expected,
        &["all_1_1_0_3", "all_2_2_0_3"],
    );
}

/** The catalog committed the `DROP`, so a crash in the mutation only finishes it later. */
#[test]
fn a_drop_of_a_column_that_crashes_finishes_after_the_restart() {
    let steps = [
        "mutation_written",
        "mutation_renamed",
        "synced",
        "published",
    ];
    check_mutation(
        "drop",
        &[],
        &steps,
        "SELECT k FROM t ORDER BY k",
        &["1", "2", "3"],
        &["all_1_1_0_3", "all_2_2_0_3"],
    );
}

/** A mutation file cannot run after its catalog transaction rolled back during the crash. */
#[test]
fn a_column_mutation_prepared_before_a_crash_keeps_the_original_schema_and_values() {
    for work in ["drop", "rename", "modify", "drop_add"] {
        let dir = Dir::new();
        let mut db = crash(&dir, &[], work, "column_prepared");
        assert_eq!(
            rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
            ["1|a", "2|b", "3|c"],
            "{work}"
        );
        assert_eq!(
            rows(&mut db, "SELECT toTypeName(v) FROM t LIMIT 1"),
            ["String"],
            "{work}"
        );
        assert_eq!(
            rows(
                &mut db,
                "SELECT count() FROM system.table_changes WHERE table_name = 't'"
            ),
            ["0"],
            "{work}"
        );
        assert!(!dir.0.join("column_alter.intent").exists());
        // A later legitimate mutation may reuse the aborted number after its intent is
        // durably gone. No stale intent may discard this one at the next reopen.
        db.execute("CHANGE TABLE t RENAME COLUMN v TO w")
            .expect("rename after recovery");
        drop(db);
        let mut db = coordinator_engine::open(&dir.0).expect("reopen the later committed alter");
        assert_eq!(
            rows(&mut db, "SELECT k, w FROM t ORDER BY k"),
            ["1|a", "2|b", "3|c"],
            "{work}"
        );
    }
}

/** The durable catalog decision survives a crash before the mutation is activated. */
#[test]
fn a_column_mutation_committed_before_a_crash_finishes_with_its_catalog() {
    for work in ["drop", "rename", "modify", "drop_add"] {
        let dir = Dir::new();
        let mut db = crash(&dir, &[], work, "column_catalog_committed");
        wait_for_mutations(&mut db);
        match work {
            "drop" => assert_eq!(rows(&mut db, "SELECT k FROM t ORDER BY k"), ["1", "2", "3"]),
            "rename" => assert_eq!(
                rows(&mut db, "SELECT k, w FROM t ORDER BY k"),
                ["1|a", "2|b", "3|c"]
            ),
            "modify" => {
                assert_eq!(
                    rows(&mut db, "SELECT toTypeName(v) FROM t LIMIT 1"),
                    ["FixedString(2)"]
                );
                assert_eq!(
                    rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
                    ["1|a\0", "2|b\0", "3|c\0"]
                );
            }
            "drop_add" => assert_eq!(
                rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
                ["1|", "2|", "3|"]
            ),
            _ => unreachable!(),
        }
        assert!(!dir.0.join("column_alter.intent").exists(), "{work}");
    }
}

/** A mutation of a part that has removed rows writes the next version beside the one in force. */
#[test]
fn a_crash_while_a_version_is_replaced_finishes_the_next_version() {
    let setup = [
        "INSERT INTO t VALUES (5, 'e'), (6, 'f'), (7, 'g')",
        "DELETE FROM t WHERE k = 5",
    ];
    let steps = [
        "mask_written",
        "mutation_written",
        "mutation_renamed",
        "synced",
        "published",
    ];
    let expected = ["1|a", "2|b", "3|c", "7|g"];
    let active = ["all_1_1_0_5", "all_2_2_0_5", "all_3_3_0_5"];
    check_mutation(
        "delete_again",
        &setup,
        &steps,
        "SELECT k, v FROM t ORDER BY k",
        &expected,
        &active,
    );
}

/**
 * A crash while a cleanup removes a part leaves it under `tmp_delete_<name>`, with whatever
 * files it still has. The next load removes that directory and takes nothing for a broken part.
 */
#[test]
fn a_crash_while_a_part_is_removed_leaves_nothing_behind() {
    let dir = crash_dir(
        "cleanup",
        &["CHANGE TABLE t MODIFY SETTING old_parts_retention = 0"],
        "removing",
    );
    let entries = table_entries(&dir);
    let doomed = entries
        .iter()
        .find(|e| e.starts_with("tmp_delete_"))
        .expect("the part being removed")
        .clone();
    // Half of its files gone, as the middle of a removal leaves them.
    let table: PathBuf = test_paths::table_directories(&dir.0)
        .pop()
        .expect("one table directory");
    std::fs::remove_file(table.join(&doomed).join("meta")).expect("remove meta");
    let mut db = coordinator_engine::open(&dir.0).expect("reopen after the crash");
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
        ["1|a", "2|b", "3|c"]
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    while table_entries(&dir) != ["all_1_2_1"] {
        assert!(
            Instant::now() < deadline,
            "the reopen removes the rest: {:?}",
            table_entries(&dir)
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

/** The directory of a database in which the child did `work` and aborted at `at`. */
fn crash_dir(work: &str, setup: &[&str], at: &str) -> Dir {
    let dir = Dir::new();
    run_crash(&dir, setup, work, at);
    dir
}
