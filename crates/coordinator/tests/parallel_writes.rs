/*! Concurrent inserts, mutations, and background merges preserve every expected row. */

mod test_paths;

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use coordinator_engine::Engine;
use coordinator_types::Value;

const ENGINES: &[&str] = &["MergeColumns ORDER BY k", "Memory"];

const THREADS: i64 = 4;

struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "coordinator_parallel_writes_{}_{n}",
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

fn run(db: &mut Box<dyn Engine>, sql: &str) {
    db.execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {} {e}", e.error_code()));
}

fn ints(db: &mut Box<dyn Engine>, sql: &str) -> Vec<i64> {
    let result = db
        .query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {} {e}", e.error_code()));
    result
        .rows
        .iter()
        .map(|row| match &row[0] {
            Value::Int64(n) => *n,
            Value::UInt64(n) => i64::try_from(*n).expect("small"),
            other => panic!("not a number: {other:?}"),
        })
        .collect()
}

fn table(engine: &str) -> (Dir, Box<dyn Engine>) {
    let dir = Dir::new();
    let mut db = dir.open();
    run(
        &mut db,
        &format!("CREATE TABLE t(k Int64) ENGINE = {engine}"),
    );
    (dir, db)
}

fn insert(keys: impl Iterator<Item = i64>) -> String {
    let values: Vec<String> = keys.map(|k| format!("({k})")).collect();
    format!("INSERT INTO t VALUES {}", values.join(", "))
}

fn delete(engine: &str, condition: &str) -> String {
    match engine {
        "Memory" => format!("CHANGE TABLE t DELETE WHERE {condition}"),
        _ => format!("DELETE FROM t WHERE {condition}"),
    }
}

#[test]
fn inserts_run_side_by_side_and_keep_every_row() {
    const STATEMENTS: i64 = 100;
    for engine in ENGINES {
        let (dir, mut db) = table(engine);
        std::thread::scope(|scope| {
            for thread in 0..THREADS {
                let dir = &dir;
                scope.spawn(move || {
                    let mut db = dir.open();
                    for statement in 0..STATEMENTS {
                        let first = (thread * STATEMENTS + statement) * 2;
                        run(&mut db, &insert([first, first + 1].into_iter()));
                    }
                });
            }
        });
        let want: Vec<i64> = (0..THREADS * STATEMENTS * 2).collect();
        assert_eq!(
            ints(&mut db, "SELECT k FROM t ORDER BY k"),
            want,
            "{engine}"
        );
    }
}

#[test]
fn deletes_run_side_by_side_and_remove_exactly_their_rows() {
    const ROWS: i64 = 2000;
    for engine in ENGINES {
        let (dir, mut db) = table(engine);

        for part in 0..4 {
            run(&mut db, &insert((0..ROWS).filter(|k| k % 4 == part)));
        }

        std::thread::scope(|scope| {
            for thread in 0..THREADS {
                let dir = &dir;
                scope.spawn(move || {
                    let mut db = dir.open();
                    for remainder in [thread, 9] {
                        run(&mut db, &delete(engine, &format!("k % 10 = {remainder}")));
                    }
                });
            }
        });
        let want: Vec<i64> = (0..ROWS).filter(|k| !matches!(k % 10, 0..=3 | 9)).collect();
        assert_eq!(
            ints(&mut db, "SELECT k FROM t ORDER BY k"),
            want,
            "{engine}"
        );
        assert_eq!(
            ints(&mut db, "SELECT count() FROM t"),
            [want.len() as i64],
            "{engine}"
        );

        assert_eq!(
            ints(
                &mut db,
                "SELECT count() FROM system.table_changes WHERE table_name = 't' AND is_complete = 0"
            ),
            [0],
            "{engine}"
        );
    }
}

#[test]
fn inserts_and_deletes_run_side_by_side() {
    const STATEMENTS: i64 = 50;
    for engine in ENGINES {
        let (dir, mut db) = table(engine);
        run(&mut db, &insert((0..100).map(|k| -k - 1)));
        std::thread::scope(|scope| {
            let dir = &dir;
            scope.spawn(move || {
                let mut db = dir.open();
                for k in 0..STATEMENTS {
                    run(&mut db, &insert([k].into_iter()));
                }
            });
            scope.spawn(move || {
                let mut db = dir.open();
                for k in 0..STATEMENTS {
                    run(&mut db, &delete(engine, &format!("k = {}", -k - 1)));
                }
            });
        });
        let want: Vec<i64> = (-100..-STATEMENTS).chain(0..STATEMENTS).collect();
        assert_eq!(
            ints(&mut db, "SELECT k FROM t ORDER BY k"),
            want,
            "{engine}"
        );
    }
}

#[test]
fn deletes_beside_background_merges_remove_exactly_their_rows() {
    const PARTS: i64 = 40;
    const PART_ROWS: i64 = 50;
    let dir = Dir::new();
    let mut db = dir.open();
    run(
        &mut db,
        "CREATE TABLE t(k Int64) ENGINE = MergeColumns ORDER BY k SETTINGS old_parts_retention = 0",
    );
    run(&mut db, "SYSTEM STOP MERGES t");
    for part in 0..PARTS {
        run(
            &mut db,
            &insert((0..PART_ROWS).map(|i| part * PART_ROWS + i)),
        );
    }
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let (dir, stop) = (&dir, &stop);
        scope.spawn(move || {
            let mut db = dir.open();
            let mut last = PARTS * PART_ROWS;
            while !stop.load(Ordering::SeqCst) {
                let count = ints(&mut db, "SELECT count() FROM t")[0];
                assert!(count <= last, "the count went up: {last} then {count}");
                last = count;
                assert_eq!(
                    ints(&mut db, "SELECT count() FROM t WHERE k % 100 = 99"),
                    [PARTS * PART_ROWS / 100]
                );
            }
        });
        let deleter = scope.spawn(move || {
            let mut db = dir.open();
            for remainder in 0..50 {
                run(
                    &mut db,
                    &format!("DELETE FROM t WHERE k % 100 = {remainder}"),
                );
            }
        });
        run(&mut db, "SYSTEM START MERGES t");
        deleter.join().expect("the deleter");
        stop.store(true, Ordering::SeqCst);
    });
    let want: Vec<i64> = (0..PARTS * PART_ROWS).filter(|k| k % 100 >= 50).collect();
    assert_eq!(ints(&mut db, "SELECT k FROM t ORDER BY k"), want);
    run(&mut db, "OPTIMIZE TABLE t FINAL");
    assert_eq!(ints(&mut db, "SELECT k FROM t ORDER BY k"), want);
    assert_eq!(
        ints(
            &mut db,
            "SELECT count() FROM system.data_parts WHERE table_name = 't' AND is_active"
        ),
        [1]
    );

    let table_dir = test_paths::table_directories(&dir.0)
        .pop()
        .expect("one table directory");
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let parts: Vec<String> = std::fs::read_dir(&table_dir)
            .expect("the table")
            .map(|entry| {
                entry
                    .expect("an entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .filter(|name| !name.starts_with("mutation_"))
            .collect();
        if parts.len() == 1 {
            break;
        }
        assert!(Instant::now() < deadline, "parts stayed behind: {parts:?}");
        std::thread::sleep(Duration::from_millis(5));
    }
}
