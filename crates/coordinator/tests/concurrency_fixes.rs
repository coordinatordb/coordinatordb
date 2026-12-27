/*! Deterministic concurrent sessions exercise table snapshots, shared metadata and independent writes. */

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use coordinator::ErrorCode;
use coordinator_engine::{Engine, EngineRegistry, builtin_registry};
use coordinator_storage_columnstore::{ColumnStoreEngine, Observer};
use coordinator_types::{QueryResult, Value};

const WAIT: Duration = Duration::from_secs(20);

struct Armed {
    table: String,
    reached: Sender<()>,
    release: Receiver<()>,
}

#[derive(Default)]
struct Gate {
    armed: Mutex<Option<Armed>>,
}

impl Gate {
    fn arm(&self, table: &str) -> Held {
        let (reached_tx, reached_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        *self.armed.lock().unwrap() = Some(Armed {
            table: table.to_string(),
            reached: reached_tx,
            release: release_rx,
        });
        Held {
            reached: reached_rx,
            release: release_tx,
        }
    }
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

struct Held {
    reached: Receiver<()>,
    release: Sender<()>,
}

impl Held {
    fn wait(&self) {
        self.reached
            .recv_timeout(WAIT)
            .expect("the statement reaches the gate");
    }

    fn release(self) {
        let _ = self.release.send(());
    }
}

struct Dir(PathBuf);

impl Dir {
    fn new(tag: &str) -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "coordinator_concurrency_{tag}_{}_{n}",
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

fn registry(gate: &Arc<Gate>) -> Arc<EngineRegistry> {
    let builtin = builtin_registry();
    let mut registry = EngineRegistry::new();
    registry
        .register(Arc::new(ColumnStoreEngine::with_observer(
            Arc::clone(gate) as Arc<dyn Observer>
        )))
        .expect("one ColumnStore engine");
    registry
        .register(Arc::clone(builtin.engine("MemoryStore").expect("built in")))
        .expect("one MemoryStore engine");
    Arc::new(registry)
}

fn open(dir: &Dir, registry: &Arc<EngineRegistry>) -> Box<dyn Engine> {
    coordinator_engine::open_with(&dir.0, Arc::clone(registry)).expect("open on disk")
}

fn run(db: &mut Box<dyn Engine>, sql: &[&str]) {
    for statement in sql {
        db.execute(statement)
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
}

fn ints(result: &QueryResult) -> Vec<i64> {
    assert_eq!(result.rows.len(), 1, "one row: {:?}", result.rows);
    result.rows[0]
        .iter()
        .map(|value| match value {
            Value::Int64(n) => *n,
            Value::UInt64(n) => i64::try_from(*n).expect("small"),
            other => panic!("not a number: {other:?}"),
        })
        .collect()
}

fn seeded(dir: &Dir, registry: &Arc<EngineRegistry>) -> Box<dyn Engine> {
    let mut db = open(dir, registry);
    run(
        &mut db,
        &[
            "CREATE TABLE m(x Int64) ENGINE = ColumnStore ORDER BY x",
            "INSERT INTO m VALUES (1)",
            "CREATE TABLE mem(x Int64) ENGINE = MemoryStore",
            "INSERT INTO mem VALUES (1)",
        ],
    );
    db
}

#[test]
fn a_statement_takes_each_table_at_its_first_read() {
    let gate = Arc::new(Gate::default());
    let registry = registry(&gate);
    let dir = Dir::new("table_snapshots");
    let mut writer = seeded(&dir, &registry);
    run(
        &mut writer,
        &[
            "CREATE DATABASE other",
            "CREATE TABLE other.t(x Int64) ENGINE = ColumnStore ORDER BY x",
            "INSERT INTO other.t VALUES (1)",
        ],
    );
    let held = gate.arm("m");
    let result = std::thread::scope(|scope| {
        let reader = scope.spawn(|| {
            open(&dir, &registry).query("SELECT (SELECT count() FROM m), (SELECT count() FROM mem), (SELECT count() FROM other.t)").map(|r| ints(&r))
        });
        held.wait();
        run(
            &mut writer,
            &[
                "INSERT INTO m VALUES (2)",
                "INSERT INTO mem VALUES (2)",
                "INSERT INTO other.t VALUES (2), (3)",
            ],
        );
        held.release();
        reader.join().expect("reader")
    });
    assert_eq!(result.expect("held query"), [1, 2, 3]);
    assert_eq!(ints(&writer.query("SELECT (SELECT count() FROM m), (SELECT count() FROM mem), (SELECT count() FROM other.t)").unwrap()), [2, 2, 3]);
}

#[test]
fn a_statement_reads_memory_rows_as_of_its_first_read() {
    let gate = Arc::new(Gate::default());
    let registry = registry(&gate);
    let dir = Dir::new("memory_snapshot");
    let mut writer = seeded(&dir, &registry);

    let held = gate.arm("m");
    let result = std::thread::scope(|scope| {
        let read = scope.spawn(|| {
            let mut reader = open(&dir, &registry);
            reader.query("SELECT (SELECT count() FROM mem), (SELECT count() FROM m), (SELECT count() FROM mem)").map(|r| ints(&r))
        });
        held.wait();
        run(
            &mut writer,
            &[
                "INSERT INTO m VALUES (2)",
                "INSERT INTO mem VALUES (2), (3)",
            ],
        );
        held.release();
        read.join().expect("the reader")
    });
    assert_eq!(result.expect("the held statement"), [1, 1, 1]);
}

#[test]
fn statements_plan_against_the_schema_another_connection_committed() {
    let gate = Arc::new(Gate::default());
    let registry = registry(&gate);
    let dir = Dir::new("schema");
    let mut a = seeded(&dir, &registry);
    let mut b = open(&dir, &registry);

    run(&mut b, &["CREATE TABLE u(x Int64)"]);
    run(&mut a, &["INSERT INTO u VALUES (1)"]);
    run(&mut b, &["ALTER TABLE u ADD COLUMN y Int64 DEFAULT 7"]);
    run(&mut a, &["INSERT INTO u VALUES (2, 8)"]);
    run(
        &mut b,
        &[
            "CREATE TABLE w(x Int64) ENGINE = MemoryStore",
            "INSERT INTO w VALUES (5)",
        ],
    );
    assert_eq!(ints(&a.query("SELECT sum(x) FROM w").unwrap()), [5]);
    run(&mut b, &["CREATE TABLE z(x Int64)"]);
    run(&mut a, &["INSERT INTO z VALUES (3)"]);
    run(&mut b, &["DROP TABLE z"]);
    let gone = a
        .query("SELECT count() FROM z")
        .expect_err("dropped elsewhere");
    assert_eq!(gone.error_code(), ErrorCode::UnknownTable);
    assert_eq!(
        ints(&b.query("SELECT count(), sum(y) FROM u").unwrap()),
        [2, 15]
    );
}

#[test]
fn writes_race_schema_changes_without_reading_a_stale_schema() {
    let gate = Arc::new(Gate::default());
    let registry = registry(&gate);
    let dir = Dir::new("schema_race");
    let _keep = seeded(&dir, &registry);
    let newest = AtomicU64::new(0);
    let stop = AtomicBool::new(false);
    let until = Instant::now() + Duration::from_millis(1500);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut ddl = open(&dir, &registry);
            let mut n = 0u64;
            while Instant::now() < until {
                n += 1;
                let engine = ["ColumnStore ORDER BY x", "MemoryStore"][(n % 2) as usize];
                let mut statements = vec![format!(
                    "CREATE TABLE side_{n}(x Int64, y Int64 DEFAULT {n}) ENGINE = {engine}"
                )];
                if n > 1 {
                    statements.push(format!("DROP TABLE side_{}", n - 1));
                }
                for sql in &statements {
                    ddl.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
                }
                newest.store(n, Ordering::SeqCst);
            }
            stop.store(true, Ordering::SeqCst);
        });
        scope.spawn(|| {
            let mut dml = open(&dir, &registry);
            while !stop.load(Ordering::SeqCst) {
                let n = newest.load(Ordering::SeqCst);
                if n == 0 {
                    std::thread::yield_now();
                    continue;
                }
                let sql = format!("INSERT INTO side_{n}(x) VALUES (1)");
                match dml.execute(&sql) {
                    Ok(()) => {}
                    Err(e) if e.error_code() == ErrorCode::UnknownTable => {}
                    Err(e) => panic!("{sql}: {e}"),
                }
                let sql = format!("SELECT count(), min(y) FROM side_{n}");
                match dml.query(&sql) {
                    Ok(result) => {
                        let values = ints(&result);
                        assert!(values[0] == 0 || values[1] == n as i64, "{sql}: {values:?}");
                    }
                    Err(e) if e.error_code() == ErrorCode::UnknownTable => {}
                    Err(e) => panic!("{sql}: {e}"),
                }
            }
        });
    });
}

#[test]
fn ddl_and_unrelated_writes_proceed_while_an_insert_reads_its_source() {
    let gate = Arc::new(Gate::default());
    let registry = registry(&gate);
    let dir = Dir::new("independent_catalog_and_table_locks");
    let mut writer = seeded(&dir, &registry);
    run(
        &mut writer,
        &[
            "CREATE TABLE target(x Int64) ENGINE = MemoryStore",
            "CREATE DATABASE other",
        ],
    );
    let held = gate.arm("m");
    std::thread::scope(|scope| {
        let insert =
            scope.spawn(|| open(&dir, &registry).execute("INSERT INTO target SELECT x FROM m"));
        held.wait();
        run(
            &mut writer,
            &[
                "CREATE TABLE created(x Int64) ENGINE = MemoryStore",
                "INSERT INTO created VALUES (7)",
                "CREATE TABLE other.created(x Int64)",
                "ALTER TABLE other.created ADD COLUMN value String",
                "DROP TABLE other.created",
                "CREATE TEMPORARY TABLE session_rows(x Int64)",
                "DROP TEMPORARY TABLE session_rows",
            ],
        );
        held.release();
        insert.join().expect("writer").expect("insert completes");
    });
    assert_eq!(
        ints(&writer.query("SELECT sum(x) FROM created").unwrap()),
        [7]
    );
    assert_eq!(
        ints(&writer.query("SELECT count() FROM target").unwrap()),
        [1]
    );
}
