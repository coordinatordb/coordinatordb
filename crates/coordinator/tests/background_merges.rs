/*!
 * Background maintenance: merges of `MergeColumns` parts and compactions of `Memory` blocks
 * are planned after a statement, run on the process's maintenance pool, and publish their
 * result themselves, without a call of the user and without a connection.
 *
 * Each test watches the pool through the engines' observers: a step of a background merge
 * runs on a thread named `coordinator-maintenance-<n>`, so an observer tells it from a
 * connection's own write, and can hold it at a step while other connections work. A mutation's
 * task runs on the same threads and is told apart by the [`Work`] of its steps. The same
 * observer holds a connection's statement in a scan, which keeps what the statement holds
 * (its snapshot of the parts) while the merge goes on. A mutation waits for a merge that has
 * taken its parts, so holding the merge holds whoever waits for the mutation. Waits for the pool
 * poll the database with a deadline.
 */

mod test_paths;

use std::cell::Cell;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use coordinator_engine::{Engine, EngineRegistry};
use coordinator_storage_memory::MemoryEngine;
use coordinator_storage_mergecolumns::{MergeColumnsEngine, Observer, Point, Work};
use coordinator_types::{ErrorCode, Value};

/** How long a test waits for the pool before it fails. */
const DEADLINE: Duration = Duration::from_secs(60);

/** Whether the calling thread is one of the maintenance pool's. */
fn on_pool() -> bool {
    std::thread::current()
        .name()
        .is_some_and(|name| name.starts_with("coordinator-maintenance-"))
}

thread_local! {
    /** What this thread of the pool renamed last: the steps after that name no [`Work`]. */
    static RENAMED: Cell<Option<Work>> = const { Cell::new(None) };
}

/** Whether `point`, reached on a thread of the pool, is a step of a mutation's task. */
fn of_a_mutation(point: Point) -> bool {
    match point {
        Point::MaskWritten | Point::PartWritten(Work::Mutation) => true,
        Point::PartRenamed(work) => {
            RENAMED.set(Some(work));
            work == Work::Mutation
        }
        Point::Synced | Point::PartsPublished => RENAMED.get() == Some(Work::Mutation),
        _ => false,
    }
}

/**
 * An observer that counts the steps background merges reach, those of mutations left out, and,
 * once armed, holds the first background merge that reaches `hold` there until it is released.
 * It also holds a connection's statement in a scan ([`Watch::hold_scan`]).
 */
#[derive(Default)]
struct Watch {
    /** The steps background merges reached, in order. */
    steps: Mutex<Vec<Point>>,
    gate: Mutex<Gate>,
    changed: Condvar,
    /** Background merges that published their part (`Point::PartsPublished` on the pool). */
    published: AtomicUsize,
    /** Where a connection's statement is held in a scan. */
    scan: Mutex<ScanHold>,
    scan_changed: Condvar,
}

/** Where [`Watch`] holds a connection's statement: see [`Watch::hold_scan`]. */
#[derive(Default)]
struct ScanHold {
    /** The table whose next scan by a connection waits. */
    table: Option<String>,
    /** A statement waits. */
    held: bool,
    released: bool,
}

/** Where [`Watch`] holds a merge. */
#[derive(Default)]
struct Gate {
    hold: Option<Point>,
    /** A merge waits at `hold`. */
    held: bool,
    released: bool,
}

impl Watch {
    /** Hold the next background merge at `point`. */
    fn arm(&self, point: Point) {
        *self.gate.lock().unwrap() = Gate {
            hold: Some(point),
            held: false,
            released: false,
        };
    }

    /** Wait until a background merge is held. */
    fn wait_held(&self) {
        let deadline = Instant::now() + DEADLINE;
        let mut gate = self.gate.lock().unwrap();
        while !gate.held {
            let left = deadline
                .checked_duration_since(Instant::now())
                .expect("no background merge reached the step in time");
            gate = self.changed.wait_timeout(gate, left).unwrap().0;
        }
    }

    /** Let the held merge go on. */
    fn release(&self) {
        let mut gate = self.gate.lock().unwrap();
        gate.released = true;
        gate.hold = None;
        self.changed.notify_all();
    }

    /** How many background merges published their part. */
    fn merged(&self) -> usize {
        self.published.load(Ordering::SeqCst)
    }

    /** Hold the next statement of a connection that starts to scan `table`. */
    fn hold_scan(&self, table: &str) {
        *self.scan.lock().unwrap() = ScanHold {
            table: Some(table.to_string()),
            held: false,
            released: false,
        };
    }

    /** Wait until a statement is held by [`hold_scan`](Watch::hold_scan). */
    fn wait_scan_held(&self) {
        let deadline = Instant::now() + DEADLINE;
        let mut scan = self.scan.lock().unwrap();
        while !scan.held {
            let left = deadline
                .checked_duration_since(Instant::now())
                .expect("no statement reached the scan in time");
            scan = self.scan_changed.wait_timeout(scan, left).unwrap().0;
        }
    }

    /** Let the held statement go on. */
    fn release_scan(&self) {
        self.scan.lock().unwrap().released = true;
        self.scan_changed.notify_all();
    }
}

impl Observer for Watch {
    fn reached(&self, table: &str, point: Point) {
        if !on_pool() || table != "t" || of_a_mutation(point) {
            return;
        }
        self.steps.lock().unwrap().push(point);
        if point == Point::PartsPublished {
            self.published.fetch_add(1, Ordering::SeqCst);
        }
        let mut gate = self.gate.lock().unwrap();
        if gate.hold == Some(point) && !gate.held {
            gate.held = true;
            self.changed.notify_all();
            while !gate.released {
                gate = self.changed.wait(gate).unwrap();
            }
        }
    }

    fn columns_read(&self, table: &str, _positions: &[usize]) {
        if on_pool() {
            return;
        }
        let mut scan = self.scan.lock().unwrap();
        if scan.table.as_deref() == Some(table) && !scan.held {
            scan.held = true;
            self.scan_changed.notify_all();
            // A failed test lets the statement go at the deadline, so its thread can be joined.
            let deadline = Instant::now() + DEADLINE;
            while !scan.released {
                let Some(left) = deadline.checked_duration_since(Instant::now()) else {
                    break;
                };
                scan = self.scan_changed.wait_timeout(scan, left).unwrap().0;
            }
        }
    }
}

/** The built-in engines, with `watch` on `MergeColumns`. */
fn registry(watch: &Arc<Watch>) -> Arc<EngineRegistry> {
    let mut registry = EngineRegistry::new();
    registry
        .register(Arc::new(MergeColumnsEngine::with_observer(
            Arc::clone(watch) as Arc<dyn Observer>,
        )))
        .expect("one MergeColumns engine");
    registry
        .register(Arc::new(MemoryEngine::new()))
        .expect("one Memory engine");
    Arc::new(registry)
}

/** A new, empty directory for a database on disk, removed by [`Dir`]'s drop. */
struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "coordinator_background_merges_{}_{n}",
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

/** The database in `path`, opened with `registry`. */
fn open(path: &Path, registry: &Arc<EngineRegistry>) -> Box<dyn Engine> {
    coordinator_engine::open_with(path, Arc::clone(registry)).expect("open on disk")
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

/** The names of the active parts of `t`. */
fn parts(db: &mut Box<dyn Engine>) -> Vec<String> {
    rows(
        db,
        "SELECT data_part_name FROM system.data_parts WHERE table_name = 't' AND is_active",
    )
}

/** Wait until `done` holds, running it again and again; fail with `what` past the deadline. */
fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + DEADLINE;
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/** The directory of table `name` of the database in `path`. */
fn table_dir(db: &mut Box<dyn Engine>, path: &Path, name: &str) -> PathBuf {
    test_paths::table_path(db, path, name)
}

/** `t(k, v)` sorted by `k`, and five one-row parts: the least the background selection merges. */
const FIVE_PARTS: &[&str] = &[
    "CREATE TABLE t(k Int64,  v String) ENGINE = MergeColumns ORDER BY k SETTINGS index_step = 1",
    "INSERT INTO t VALUES (5, 'e')",
    "INSERT INTO t VALUES (1, 'a')",
    "INSERT INTO t VALUES (4, 'd')",
    "INSERT INTO t VALUES (2, 'b')",
    "INSERT INTO t VALUES (3, 'c')",
];

const FIVE_ROWS: &[&str] = &["1|a", "2|b", "3|c", "4|d", "5|e"];

/** The `t` of [`FIVE_PARTS`], whose replaced parts go as soon as no reader holds them. */
const NO_LIFETIME: &str = "CREATE TABLE t(k Int64,  v String) ENGINE = MergeColumns ORDER BY k SETTINGS index_step = 1, old_parts_retention = 0";

#[test]
fn parts_merge_in_the_background_without_a_statement() {
    let dir = Dir::new();
    let watch = Arc::new(Watch::default());
    let mut db = open(&dir.0, &registry(&watch));
    run(&mut db, &[NO_LIFETIME]);
    run(&mut db, &FIVE_PARTS[1..]);
    wait_for("the background merge", || watch.merged() == 1);
    assert_eq!(parts(&mut db), ["all_1_5_1"]);
    assert_eq!(rows(&mut db, "SELECT k, v FROM t"), FIVE_ROWS);
    let steps = watch.steps.lock().unwrap().clone();
    assert_eq!(steps[0], Point::MergeStarted);
    let tail: Vec<Point> = steps
        .iter()
        .copied()
        .filter(|p| !matches!(p, Point::MergeGranuleWritten | Point::PartRemoving))
        .collect();
    assert_eq!(
        tail,
        [
            Point::MergeStarted,
            Point::PartWritten(Work::Merge),
            Point::PartRenamed(Work::Merge),
            Point::Synced,
            Point::PartsPublished
        ],
        "the merge writes its part, renames it, and publishes it"
    );
    // The inputs go once their lifetime has passed: the table's directory holds the merged part.
    let table_dir = table_dir(&mut db, &dir.0, "t");
    wait_for("the inputs to be removed", || {
        std::fs::read_dir(&table_dir).unwrap().count() == 1
    });
    wait_for("the inputs to leave the system table", || {
        rows(
            &mut db,
            "SELECT data_part_name, is_active FROM system.data_parts WHERE table_name = 't'",
        ) == ["all_1_5_1|1"]
    });
}

/**
 * A replaced part stays on disk for `old_parts_retention` seconds, 480 by default, and
 * `system.data_parts` shows it as outdated.
 */
#[test]
fn a_replaced_part_stays_for_its_lifetime() {
    let dir = Dir::new();
    let watch = Arc::new(Watch::default());
    let mut db = open(&dir.0, &registry(&watch));
    run(&mut db, FIVE_PARTS);
    wait_for("the background merge", || watch.merged() == 1);
    let table_dir = table_dir(&mut db, &dir.0, "t");
    assert_eq!(std::fs::read_dir(&table_dir).unwrap().count(), 6);
    assert_eq!(
        rows(
            &mut db,
            "SELECT data_part_name, is_active, deactivated_at > 0 FROM system.data_parts WHERE table_name = 't' ORDER BY data_part_name"
        ),
        [
            "all_1_1_0|0|1",
            "all_1_5_1|1|0",
            "all_2_2_0|0|1",
            "all_3_3_0|0|1",
            "all_4_4_0|0|1",
            "all_5_5_0|0|1"
        ]
    );
}

#[test]
fn readers_and_writers_go_on_while_a_merge_runs() {
    let dir = Dir::new();
    let watch = Arc::new(Watch::default());
    let registry = registry(&watch);
    let mut db = open(&dir.0, &registry);
    watch.arm(Point::MergeGranuleWritten);
    run(&mut db, FIVE_PARTS);
    watch.wait_held();
    // The merge holds no lock while it runs: another connection reads and writes.
    let path = dir.0.clone();
    let other = std::thread::spawn(move || {
        let mut db = open(&path, &registry);
        run(&mut db, &["INSERT INTO t VALUES (6, 'f')"]);
        rows(&mut db, "SELECT count() FROM t")
    });
    assert_eq!(other.join().unwrap(), ["6"]);
    run(&mut db, &["INSERT INTO t VALUES (7, 'g')"]);
    assert_eq!(rows(&mut db, "SELECT count() FROM t"), ["7"]);
    watch.release();
    wait_for("the background merge", || watch.merged() == 1);
    assert_eq!(
        rows(&mut db, "SELECT k FROM t ORDER BY k"),
        ["1", "2", "3", "4", "5", "6", "7"]
    );
    assert_eq!(parts(&mut db), ["all_1_5_1", "all_6_6_0", "all_7_7_0"]);
}

#[test]
fn a_writer_waits_for_a_publication_and_succeeds() {
    let dir = Dir::new();
    let watch = Arc::new(Watch::default());
    let registry = registry(&watch);
    let mut db = open(&dir.0, &registry);
    // The publication holds the table's commit lock from its rename to its swap.
    watch.arm(Point::Synced);
    run(&mut db, FIVE_PARTS);
    watch.wait_held();
    let path = dir.0.clone();
    let writer = std::thread::spawn(move || {
        let mut db = open(&path, &registry);
        db.execute("INSERT INTO t VALUES (6, 'f')")
            .map_err(|e| e.error_code())
    });
    std::thread::sleep(Duration::from_millis(100));
    assert!(
        !writer.is_finished(),
        "the writer waits for the publication"
    );
    watch.release();
    assert_eq!(writer.join().unwrap(), Ok(()));
    wait_for("the background merge", || watch.merged() == 1);
    assert_eq!(parts(&mut db), ["all_1_5_1", "all_6_6_0"]);
}

/**
 * A `DELETE` that comes while a merge publishes waits for it (a mutation takes its number under
 * the table's commit lock, which the publication holds), and so the mutation comes after the
 * merge: it finds the merged part, and removes its rows by their positions there, which are not
 * those of the inputs.
 */
#[test]
fn a_delete_waits_for_a_publication_and_removes_from_the_merged_part() {
    let dir = Dir::new();
    let watch = Arc::new(Watch::default());
    let registry = registry(&watch);
    let mut db = open(&dir.0, &registry);
    watch.arm(Point::Synced);
    run(&mut db, FIVE_PARTS);
    watch.wait_held();
    let path = dir.0.clone();
    let deleter = std::thread::spawn(move || {
        let mut db = open(&path, &registry);
        db.execute("DELETE FROM t WHERE k = 3")
            .map_err(|e| e.error_code())
    });
    std::thread::sleep(Duration::from_millis(100));
    assert!(
        !deleter.is_finished(),
        "the DELETE waits for the publication"
    );
    watch.release();
    assert_eq!(deleter.join().unwrap(), Ok(()));
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
        ["1|a", "2|b", "4|d", "5|e"]
    );
    assert_eq!(
        parts(&mut db),
        ["all_1_5_1_6"],
        "the new version of the merged part"
    );
}

/**
 * Statement after statement mutates every part of the table, all but a moment between them, and
 * mutations come before merges. A merge still gets through at such a moment, and finds nothing
 * stale: the parts it takes are at one version, and its part takes that version. The limits keep
 * merges out until the statements run, so the merge has to find its moment among them.
 */
#[test]
fn a_stream_of_mutations_lets_a_merge_through() {
    let dir = Dir::new();
    let watch = Arc::new(Watch::default());
    let registry = registry(&watch);
    let mut db = open(&dir.0, &registry);
    run(
        &mut db,
        &[
            "CREATE TABLE t(k Int64,  v String) ENGINE = MergeColumns ORDER BY k \
                    SETTINGS index_step = 1, max_merge_bytes = 1, max_merge_bytes_when_busy = 1",
        ],
    );
    run(&mut db, &FIVE_PARTS[1..]);
    let path = dir.0.clone();
    let stream = std::thread::spawn({
        let watch = Arc::clone(&watch);
        move || {
            let mut db = open(&path, &registry);
            let deadline = Instant::now() + DEADLINE;
            let mut statements = 0;
            while watch.merged() == 0 && Instant::now() < deadline {
                run(&mut db, &["DELETE FROM t WHERE k = 99"]);
                statements += 1;
            }
            statements
        }
    });
    std::thread::sleep(Duration::from_millis(50));
    run(
        &mut db,
        &[
            "CHANGE TABLE t MODIFY SETTING max_merge_bytes = 161061273600, max_merge_bytes_when_busy = 1048576",
        ],
    );
    let statements = stream.join().unwrap();
    assert_eq!(
        watch.merged(),
        1,
        "the merge was published while statement after statement mutated the table"
    );
    // Each statement took the next number after the five blocks, the settings' change took none.
    assert_eq!(parts(&mut db), [format!("all_1_5_1_{}", 5 + statements)]);
    assert_eq!(rows(&mut db, "SELECT k, v FROM t ORDER BY k"), FIVE_ROWS);
}

/**
 * A reader holds the parts its statement started with: a merge publishes meanwhile, and they
 * stay on disk however short their lifetime, until the reader is done. Then they go.
 */
#[test]
fn a_reader_keeps_its_parts_while_a_merge_replaces_them() {
    let dir = Dir::new();
    let watch = Arc::new(Watch::default());
    let registry = registry(&watch);
    let mut db = open(&dir.0, &registry);
    run(&mut db, &[NO_LIFETIME, "SYSTEM STOP MERGES t"]);
    run(&mut db, &FIVE_PARTS[1..]);
    let table = table_dir(&mut db, &dir.0, "t");
    watch.hold_scan("t");
    std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            rows(
                &mut open(&dir.0, &registry),
                "SELECT k, v FROM t ORDER BY k",
            )
        });
        watch.wait_scan_held();
        run(&mut db, &["SYSTEM START MERGES t"]);
        wait_for("the background merge", || watch.merged() == 1);
        // The next statement reads the merged part; the reader goes on with its own.
        assert_eq!(parts(&mut db), ["all_1_5_1"]);
        assert_eq!(rows(&mut db, "SELECT count() FROM t"), ["5"]);
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(
            std::fs::read_dir(&table).unwrap().count(),
            6,
            "the reader holds the inputs"
        );
        watch.release_scan();
        assert_eq!(reader.join().unwrap(), FIVE_ROWS);
    });
    wait_for("the inputs to be removed", || {
        std::fs::read_dir(&table).unwrap().count() == 1
    });
}

/**
 * Mutations that come during a merge wait for it: the merge has taken the
 * parts, so nothing of them runs and the rows stay as they are until it publishes. It is not made
 * stale; its part is published, and the mutations then reach that part one by one, under the
 * positions it has, not those of the inputs. A statement that does not wait returns at once, and
 * one that does waits for the merge too.
 */
#[test]
fn mutations_during_a_merge_wait_for_it_and_reach_the_merged_part() {
    let dir = Dir::new();
    let watch = Arc::new(Watch::default());
    let registry = registry(&watch);
    let mut db = open(&dir.0, &registry);
    watch.arm(Point::MergeGranuleWritten);
    run(&mut db, FIVE_PARTS);
    watch.wait_held();
    let before = parts(&mut db);
    run(
        &mut db,
        &[
            "DELETE FROM t WHERE k = 3 SETTINGS wait_for_deletes = 0",
            "CHANGE TABLE t UPDATE v = 'B' WHERE k = 2",
        ],
    );
    let path = dir.0.clone();
    let waiter = {
        let registry = Arc::clone(&registry);
        std::thread::spawn(move || {
            let mut db = open(&path, &registry);
            db.execute("DELETE FROM t WHERE k = 4")
                .map_err(|e| e.error_code())
        })
    };
    wait_for("the third mutation", || {
        rows(
            &mut db,
            "SELECT count() FROM system.table_changes WHERE table_name = 't' AND is_complete = 0",
        ) == ["3"]
    });
    std::thread::sleep(Duration::from_millis(100));
    assert!(!waiter.is_finished(), "the DELETE waits for the merge");
    assert_eq!(
        parts(&mut db),
        before,
        "no mutation touched a part the merge has taken"
    );
    assert_eq!(rows(&mut db, "SELECT k, v FROM t ORDER BY k"), FIVE_ROWS);
    watch.release();
    assert_eq!(waiter.join().unwrap(), Ok(()));
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
        ["1|a", "2|B", "5|e"]
    );
    assert_eq!(watch.merged(), 1, "the merge was published");
    assert_eq!(parts(&mut db), ["all_1_5_1_8"]);
    let versions = rows(
        &mut db,
        "SELECT data_part_name FROM system.data_parts WHERE table_name = 't' AND min_source_block = 1 AND max_source_block = 5 ORDER BY data_part_name",
    );
    assert_eq!(
        versions,
        ["all_1_5_1", "all_1_5_1_6", "all_1_5_1_7", "all_1_5_1_8"],
        "the merged part, then a version per mutation"
    );
    let table_dir = table_dir(&mut db, &dir.0, "t");
    assert!(
        std::fs::read_dir(&table_dir).unwrap().all(|e| !e
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("tmp_")),
        "nothing is left half written"
    );
    // The table merges as it is now: FINAL rewrites the part one level deeper, at its version.
    run(&mut db, &["OPTIMIZE TABLE t FINAL"]);
    assert_eq!(parts(&mut db), ["all_1_5_2_8"]);
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
        ["1|a", "2|B", "5|e"]
    );
}

#[test]
fn optimize_and_drop_cancel_the_background_merge() {
    let dir = Dir::new();
    let watch = Arc::new(Watch::default());
    let registry = registry(&watch);
    let mut db = open(&dir.0, &registry);
    watch.arm(Point::MergeGranuleWritten);
    run(&mut db, FIVE_PARTS);
    watch.wait_held();
    // OPTIMIZE cancels the merge and waits for it to stop, which the held merge does as
    // soon as it is let go.
    let release = {
        let watch = Arc::clone(&watch);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            watch.release();
        })
    };
    run(&mut db, &["OPTIMIZE TABLE t FINAL"]);
    release.join().unwrap();
    assert_eq!(parts(&mut db), ["all_1_5_1"]);
    assert_eq!(watch.merged(), 0, "the background merge was cancelled");
    assert_eq!(rows(&mut db, "SELECT k, v FROM t"), FIVE_ROWS);
    run(&mut db, &["DROP TABLE t SYNC"]);
    assert!(
        test_paths::table_directories(&dir.0).is_empty(),
        "the dropped table's files are gone"
    );
}

/**
 * `SYSTEM STOP MERGES` cancels a merge a `DELETE` of another connection waits for, and waits for
 * the merge alone, not for that statement. The cancelled merge publishes nothing and takes its
 * directory away. Stopped merges stop the mutation too, so the `DELETE` waits on
 * until `SYSTEM START MERGES`, and then the mutation runs and the statement ends.
 */
#[test]
fn a_stop_cancels_a_merge_without_waiting_for_a_delete_that_waits_for_it() {
    let dir = Dir::new();
    let watch = Arc::new(Watch::default());
    let registry = registry(&watch);
    let mut db = open(&dir.0, &registry);
    watch.arm(Point::MergeGranuleWritten);
    run(&mut db, FIVE_PARTS);
    watch.wait_held();
    let table = table_dir(&mut db, &dir.0, "t");
    let path = dir.0.clone();
    let deleter = {
        let registry = Arc::clone(&registry);
        std::thread::spawn(move || {
            let mut db = open(&path, &registry);
            db.execute("DELETE FROM t WHERE k = 3")
                .map_err(|e| e.error_code())
        })
    };
    wait_for("the mutation", || {
        rows(
            &mut db,
            "SELECT count() FROM system.table_changes WHERE table_name = 't' AND is_complete = 0",
        ) == ["1"]
    });
    // The stop waits for the merge, which stops as soon as it is let go.
    let release = {
        let watch = Arc::clone(&watch);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            watch.release();
        })
    };
    run(&mut db, &["SYSTEM STOP MERGES t"]);
    release.join().unwrap();
    assert_eq!(watch.merged(), 0, "the cancelled merge was not published");
    wait_for("the merged part to be discarded", || {
        std::fs::read_dir(&table)
            .unwrap()
            .all(|e| !e.unwrap().file_name().to_string_lossy().starts_with("tmp_"))
    });
    assert_eq!(parts(&mut db).len(), 5);
    assert_eq!(rows(&mut db, "SELECT k, v FROM t ORDER BY k"), FIVE_ROWS);
    std::thread::sleep(Duration::from_millis(100));
    assert!(
        !deleter.is_finished(),
        "the DELETE waits for its mutation, stopped with the merges"
    );
    run(&mut db, &["SYSTEM START MERGES t"]);
    assert_eq!(deleter.join().unwrap(), Ok(()));
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM t ORDER BY k"),
        ["1|a", "2|b", "4|d", "5|e"]
    );
}

#[test]
fn stopped_merges_plan_nothing_and_refuse_optimize() {
    let dir = Dir::new();
    let watch = Arc::new(Watch::default());
    let mut db = open(&dir.0, &registry(&watch));
    run(&mut db, &[FIVE_PARTS[0], "SYSTEM STOP MERGES t"]);
    run(&mut db, &FIVE_PARTS[1..]);
    let err = db.execute("OPTIMIZE TABLE t").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::MergesStopped);
    assert!(err.message().contains("table t "), "{err}");
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(parts(&mut db).len(), 5);
    assert!(
        watch.steps.lock().unwrap().is_empty(),
        "nothing was planned"
    );
    // START plans at once, without a write.
    run(&mut db, &["SYSTEM START MERGES t"]);
    wait_for("the background merge", || watch.merged() == 1);
    assert_eq!(parts(&mut db), ["all_1_5_1"]);
    // Without a table: every table of the databases the connection has open, those
    // created in them later too.
    run(
        &mut db,
        &[
            "SYSTEM STOP MERGES",
            "CREATE TABLE u(k Int64) ENGINE = MergeColumns ORDER BY k",
        ],
    );
    assert_eq!(
        db.execute("OPTIMIZE TABLE u").unwrap_err().error_code(),
        ErrorCode::MergesStopped
    );
    // A Memory table has no merges to stop.
    run(
        &mut db,
        &[
            "CREATE TEMPORARY TABLE tu(k Int64) ENGINE = Memory",
            "OPTIMIZE TABLE tu",
        ],
    );
    run(
        &mut db,
        &["SYSTEM START MERGES default.u", "OPTIMIZE TABLE u"],
    );
    assert_eq!(
        db.execute("OPTIMIZE TABLE t").unwrap_err().error_code(),
        ErrorCode::MergesStopped
    );
    run(&mut db, &["SYSTEM START MERGES", "OPTIMIZE TABLE t"]);
    for (sql, code) in [
        ("SYSTEM STOP MERGES nope", ErrorCode::UnknownTable),
        ("SYSTEM START MERGES nope.t", ErrorCode::UnknownDatabase),
    ] {
        assert_eq!(db.execute(sql).unwrap_err().error_code(), code, "{sql}");
    }
}

/**
 * A read of the sizes in `system.data_parts` beside the cleanup that removes parts: it lists each part
 * once, never both active and outdated, and what it lists keeps its files until it has read them.
 */
#[test]
fn system_parts_reads_beside_the_removal_of_parts() {
    let dir = Dir::new();
    let watch = Arc::new(Watch::default());
    let registry = registry(&watch);
    let mut db = open(&dir.0, &registry);
    run(
        &mut db,
        &[
            "CREATE TABLE t(k Int64) ENGINE = MergeColumns ORDER BY k SETTINGS old_parts_retention = 0",
            "INSERT INTO t VALUES (1)",
        ],
    );
    let done = Arc::new(AtomicBool::new(false));
    let reader = {
        let (path, registry, done) = (dir.0.clone(), Arc::clone(&registry), Arc::clone(&done));
        std::thread::spawn(move || {
            let mut db = open(&path, &registry);
            while !done.load(Ordering::Relaxed) {
                let names = rows(
                    &mut db,
                    "SELECT data_part_name, compressed_bytes FROM system.data_parts WHERE table_name = 't'",
                );
                let unique: HashSet<&String> = names.iter().collect();
                assert_eq!(unique.len(), names.len(), "{names:?}");
                rows(
                    &mut db,
                    "SELECT compressed_bytes FROM system.column_catalog WHERE table_name = 't'",
                );
            }
        })
    };
    for k in 2..200 {
        run(
            &mut db,
            &[
                &format!("INSERT INTO t VALUES ({k})"),
                "OPTIMIZE TABLE t FINAL",
            ],
        );
    }
    done.store(true, Ordering::Relaxed);
    reader.join().expect("the reader never fails");
    assert_eq!(rows(&mut db, "SELECT count() FROM t"), ["199"]);
}

#[test]
fn an_in_memory_database_publishes_without_a_statement() {
    let watch = Arc::new(Watch::default());
    let mut db = coordinator_engine::open_in_memory_with(registry(&watch)).expect("open in memory");
    run(&mut db, FIVE_PARTS);
    // The task publishes its own result: nothing here runs a statement until it has.
    wait_for("the background merge", || watch.merged() == 1);
    assert_eq!(parts(&mut db), ["all_1_5_1"]);
    assert_eq!(rows(&mut db, "SELECT k, v FROM t"), FIVE_ROWS);
}

#[test]
fn a_database_opened_again_merges_what_it_holds() {
    let dir = Dir::new();
    let watch = Arc::new(Watch::default());
    let registry = registry(&watch);
    let mut db = open(&dir.0, &registry);
    run(&mut db, &[FIVE_PARTS[0], "SYSTEM STOP MERGES t"]);
    run(&mut db, &FIVE_PARTS[1..]);
    drop(db);
    // The stop was the process's while the database was open; the first opener plans.
    let mut db = open(&dir.0, &registry);
    wait_for("the background merge", || watch.merged() == 1);
    assert_eq!(parts(&mut db), ["all_1_5_1"]);
}

#[test]
fn closing_the_database_during_a_merge_releases_it() {
    let dir = Dir::new();
    let watch = Arc::new(Watch::default());
    let registry = registry(&watch);
    let mut db = open(&dir.0, &registry);
    watch.arm(Point::MergeGranuleWritten);
    run(&mut db, FIVE_PARTS);
    watch.wait_held();
    let release = {
        let watch = Arc::clone(&watch);
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(100));
            watch.release();
        })
    };
    // The last connection cancels the merge and waits for it to stop.
    drop(db);
    release.join().unwrap();
    let table_dir = test_paths::table_directories(&dir.0)
        .pop()
        .expect("one table directory");
    let names: Vec<String> = std::fs::read_dir(&table_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        names.iter().all(|n| !n.starts_with("tmp_")),
        "the cancelled merge removed its directory: {names:?}"
    );
    // Nothing of the process holds the database: the lock taken now is its only holder.
    let lock = coordinator_files::DirectoryLock::acquire(&dir.0).expect("the directory's lock");
    assert_eq!(
        Arc::strong_count(&lock),
        1,
        "no task of the pool holds the database"
    );
    drop(lock);
    let mut db = open(&dir.0, &registry);
    wait_for("the background merge after the reopen", || {
        watch.merged() == 1
    });
    assert_eq!(rows(&mut db, "SELECT k, v FROM t"), FIVE_ROWS);
}
