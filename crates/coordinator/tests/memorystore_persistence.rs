/*! Durable Memory journals: real SQL, complete reopen, physical state, and concurrent commits. */

#[path = "../../coordinator-functions/tests/golden/reference_sql.rs"]
mod reference_sql;
mod test_paths;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use coordinator::Connection;
use coordinator_engine::{Engine, EngineRegistry, builtin_registry};
use coordinator_storage_memorystore::{MemoryStoreEngine, Observer, Point, RecoveredBlock};
use coordinator_types::{ErrorCode, Value};

const WAIT: Duration = Duration::from_secs(30);

struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "coordinator_memory_persistence_{}_{n}",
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

fn run(db: &mut Box<dyn Engine>, statements: &[&str]) {
    for sql in statements {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

fn values(db: &mut Box<dyn Engine>, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}")).rows
}

fn ints(values: &[i64]) -> Vec<Vec<Value>> {
    values
        .iter()
        .map(|&value| vec![Value::Int64(value)])
        .collect()
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct Recovery {
    commit: u64,
    next_block: u64,
    blocks: Vec<RecoveredBlock>,
}

#[derive(Default)]
struct State {
    recovered: Mutex<HashMap<String, Recovery>>,
    rewritten: Mutex<u64>,
    snapshot: Mutex<Option<(Sender<()>, Receiver<()>)>>,
}

impl Observer for State {
    fn recovered(&self, table: &str, commit: u64, next_block: u64, blocks: &[RecoveredBlock]) {
        self.recovered.lock().unwrap().insert(
            table.to_owned(),
            Recovery {
                commit,
                next_block,
                blocks: blocks.to_vec(),
            },
        );
    }

    fn rewritten(&self, _table: &str, _blocks: u64) {
        *self.rewritten.lock().unwrap() += 1;
    }

    fn reached(&self, table: &str, point: Point) {
        if table != "m" || point != Point::SnapshotBlockWritten {
            return;
        }
        if let Some((entered, release)) = self.snapshot.lock().unwrap().take() {
            let _ = entered.send(());
            let _ = release.recv_timeout(WAIT);
        }
    }
}

impl State {
    fn recovery(&self, table: &str) -> Recovery {
        self.recovered.lock().unwrap()[table].clone()
    }
}

fn observed_registry(state: &Arc<State>) -> Arc<EngineRegistry> {
    let builtin = builtin_registry();
    let mut registry = EngineRegistry::new();
    registry
        .register(Arc::clone(builtin.engine("ColumnStore").expect("built in")))
        .expect("ColumnStore");
    registry
        .register(Arc::new(MemoryStoreEngine::with_observer(state.clone())))
        .expect("MemoryStore");
    Arc::new(registry)
}

fn observed_open(dir: &Dir, state: &Arc<State>) -> Box<dyn Engine> {
    coordinator_engine::open_with(&dir.0, observed_registry(state)).expect("open observed")
}

/** Every successful type-family case round-trips through a real on-disk INSERT and reopen. */
#[test]
fn every_supported_column_type_survives_reopen() {
    const GOLDEN: &str = include_str!("golden/families.tsv");
    let mut checked = 0;
    for line in GOLDEN.lines().filter(|line| !line.is_empty()) {
        let fields = line.split('\t').collect::<Vec<_>>();
        if fields.len() < 4 || fields.last().is_some_and(|field| field.starts_with('!')) {
            continue;
        }
        let (ty, insert) = (fields[0], reference_sql::project_sql(fields[1]));
        let dir = Dir::new();
        let before = {
            let mut db = Connection::open(&dir.0).expect("open");
            db.execute(&format!("CREATE TABLE t(c {ty}) ENGINE = MemoryStore"))
                .unwrap_or_else(|e| panic!("{ty}: {e}"));
            db.execute(&format!("INSERT INTO t {insert}"))
                .unwrap_or_else(|e| panic!("{ty} {insert}: {e}"));
            db.query("SELECT c FROM t").expect("before").rows
        };
        assert!(!before.is_empty(), "{ty}");
        let mut db = Connection::open(&dir.0).expect("reopen");
        let after = db.query("SELECT c FROM t").expect("after").rows;
        assert_eq!(after, before, "{ty} {insert}");
        checked += 1;
    }
    assert!(
        checked >= 60,
        "the type matrix was not exercised: {checked}"
    );
}

#[test]
fn caps_mutations_optimization_and_next_block_restore_exactly() {
    let dir = Dir::new();
    let state = Arc::new(State::default());
    let mut db = observed_open(&dir, &state);
    run(
        &mut db,
        &[
            "CREATE TABLE m(k Int64, v String) ENGINE = MemoryStore SETTINGS max_rows = 3",
            "SYSTEM STOP MERGES m",
            "INSERT INTO m VALUES (1, 'a'), (2, 'b')",
            "INSERT INTO m VALUES (3, 'c'), (4, 'd')",
            "INSERT INTO m VALUES (5, 'e')",
            "ALTER TABLE m DELETE WHERE k = 4",
            "ALTER TABLE m UPDATE v = 'u' WHERE k IN (3, 5)",
            "ALTER TABLE m DELETE WHERE 0",
            "ALTER TABLE m MODIFY SETTING max_rows = 3",
        ],
    );
    for sql in [
        "INSERT INTO m VALUES (6, 1 % 0)",
        "ALTER TABLE m UPDATE k = 1 % (k - 3) WHERE 1",
    ] {
        assert_eq!(
            db.execute(sql).unwrap_err().error_code(),
            ErrorCode::IllegalDivision
        );
    }
    assert_eq!(
        values(&mut db, "SELECT k, v FROM m"),
        [
            vec![Value::Int64(3), Value::string("u")],
            vec![Value::Int64(5), Value::string("u")],
        ]
    );
    drop(db);

    let mut db = observed_open(&dir, &state);
    let recovered = state.recovery("m");
    assert_eq!(recovered.commit, 5);
    assert_eq!(recovered.next_block, 4);
    assert_eq!(recovered.blocks.len(), 2);
    assert_eq!((recovered.blocks[0].id, recovered.blocks[0].rows), (2, 2));
    assert_eq!(recovered.blocks[0].removed, [1]);
    assert_eq!((recovered.blocks[1].id, recovered.blocks[1].rows), (3, 1));
    assert!(recovered.blocks[1].removed.is_empty());
    run(&mut db, &["OPTIMIZE TABLE m FINAL"]);
    drop(db);

    let mut db = observed_open(&dir, &state);
    let recovered = state.recovery("m");
    assert_eq!(recovered.commit, 6);
    assert_eq!(recovered.next_block, 4);
    assert!(
        recovered
            .blocks
            .iter()
            .all(|block| block.removed.is_empty())
    );
    run(&mut db, &["INSERT INTO m VALUES (6, 'f')"]);
    drop(db);

    let mut db = observed_open(&dir, &state);
    assert_eq!(state.recovery("m").next_block, 5);
    assert_eq!(
        values(&mut db, "SELECT k, v FROM m ORDER BY k"),
        [
            vec![Value::Int64(3), Value::string("u")],
            vec![Value::Int64(5), Value::string("u")],
            vec![Value::Int64(6), Value::string("f")],
        ]
    );
}

#[test]
fn old_block_schemas_and_generated_columns_survive_column_alter() {
    let dir = Dir::new();
    let mut db = dir.open();
    run(
        &mut db,
        &[
            "CREATE TABLE t(id Int64, k Int64, d Int64 DEFAULT id * 10, \
             m Int64 REALIZED id + 1, a Int64 ALIAS id + 2) ENGINE = MemoryStore",
            "INSERT INTO t(id, k) VALUES (1, 10)",
            "ALTER TABLE t RENAME COLUMN k TO v, ADD COLUMN n String DEFAULT 'declared'",
            "ALTER TABLE t MODIFY COLUMN v String",
            "INSERT INTO t(id, v) VALUES (2, '20')",
            "ALTER TABLE t DROP COLUMN m",
            "OPTIMIZE TABLE t FINAL",
        ],
    );
    let before = values(&mut db, "SELECT id, v, d, a, n FROM t ORDER BY id");
    assert_eq!(before.len(), 2);
    drop(db);
    let mut db = dir.open();
    assert_eq!(
        values(&mut db, "SELECT id, v, d, a, n FROM t ORDER BY id"),
        before
    );
    assert_eq!(
        values(&mut db, "SELECT toTypeName(v), n FROM t ORDER BY id"),
        [
            vec![Value::string("String"), Value::string("")],
            vec![Value::string("String"), Value::string("declared")],
        ]
    );
}

#[test]
fn rename_drop_recreate_and_multiple_connections_keep_uuid_lifecycle() {
    let dir = Dir::new();
    let mut first = dir.open();
    let mut second = dir.open();
    run(
        &mut first,
        &[
            "CREATE TABLE m(k Int64) ENGINE = MemoryStore",
            "INSERT INTO m VALUES (1)",
            "RENAME TABLE m TO renamed",
        ],
    );
    assert_eq!(values(&mut second, "SELECT k FROM renamed"), ints(&[1]));
    run(&mut first, &["DROP TABLE renamed SYNC"]);
    run(
        &mut second,
        &[
            "CREATE TABLE renamed(k String) ENGINE = MemoryStore",
            "INSERT INTO renamed VALUES ('new')",
        ],
    );
    drop((first, second));
    let mut db = dir.open();
    assert_eq!(
        values(&mut db, "SELECT k FROM renamed"),
        [[Value::string("new")]]
    );
    let table = test_paths::table_path(&mut db, &dir.0, "renamed");
    assert!(table.join("memory.bin").is_file());
    assert_eq!(
        values(
            &mut db,
            "SELECT length(data_directories) FROM system.table_catalog WHERE object_name = 'renamed'"
        ),
        [[Value::UInt64(1)]]
    );
    run(
        &mut db,
        &[
            "CREATE TEMPORARY TABLE session(k Int64) ENGINE = MemoryStore",
            "INSERT INTO session VALUES (9)",
        ],
    );
    assert_eq!(values(&mut db, "SELECT k FROM session"), ints(&[9]));
    assert_eq!(
        values(
            &mut db,
            "SELECT length(data_directories) FROM system.table_catalog WHERE is_session_scoped"
        ),
        [[Value::UInt64(0)]]
    );
    assert_eq!(test_paths::table_directories(&dir.0).len(), 1);
    assert!(!dir.0.join("session").exists());
}

struct Gate {
    armed: Mutex<Option<(Sender<()>, Receiver<()>)>>,
    recovered: Mutex<Option<Recovery>>,
}

impl Observer for Gate {
    fn reached(&self, table: &str, point: Point) {
        if table != "m" || point != Point::Synced {
            return;
        }
        let armed = self.armed.lock().unwrap().take();
        if let Some((reached, release)) = armed {
            let _ = reached.send(());
            let _ = release.recv_timeout(WAIT);
        }
    }

    fn recovered(&self, _table: &str, commit: u64, next_block: u64, blocks: &[RecoveredBlock]) {
        *self.recovered.lock().unwrap() = Some(Recovery {
            commit,
            next_block,
            blocks: blocks.to_vec(),
        });
    }
}

#[test]
fn readers_continue_while_insert_mutation_and_compaction_share_commit_order() {
    let dir = Dir::new();
    let gate = Arc::new(Gate {
        armed: Mutex::new(None),
        recovered: Mutex::new(None),
    });
    let registry = {
        let builtin = builtin_registry();
        let mut registry = EngineRegistry::new();
        registry
            .register(Arc::clone(builtin.engine("ColumnStore").expect("built in")))
            .expect("ColumnStore");
        registry
            .register(Arc::new(MemoryStoreEngine::with_observer(gate.clone())))
            .expect("MemoryStore");
        Arc::new(registry)
    };
    let open = || coordinator_engine::open_with(&dir.0, registry.clone()).expect("open gated");
    let mut setup = open();
    run(
        &mut setup,
        &[
            "CREATE TABLE m(k Int64) ENGINE = MemoryStore",
            "INSERT INTO m VALUES (1), (2), (3), (4)",
            "ALTER TABLE m DELETE WHERE k = 4",
        ],
    );
    let (reached_tx, reached) = mpsc::channel();
    let (release_tx, release) = mpsc::channel();
    *gate.armed.lock().unwrap() = Some((reached_tx, release));
    let path = dir.0.clone();
    let registry_for_thread = registry.clone();
    let writer = std::thread::spawn(move || {
        let mut db = coordinator_engine::open_with(&path, registry_for_thread).expect("writer");
        db.execute("INSERT INTO m VALUES (5), (6)").expect("insert");
    });
    reached.recv_timeout(WAIT).expect("insert reached sync");
    let second_path = dir.0.clone();
    let second_registry = registry.clone();
    let second = std::thread::spawn(move || {
        let mut db = coordinator_engine::open_with(&second_path, second_registry).expect("second");
        db.execute("INSERT INTO m VALUES (7)")
            .expect("second insert");
    });
    let updater_path = dir.0.clone();
    let updater_registry = registry.clone();
    let updater = std::thread::spawn(move || {
        let mut db =
            coordinator_engine::open_with(&updater_path, updater_registry).expect("updater");
        db.execute("ALTER TABLE m UPDATE k = 30 WHERE k = 3")
            .expect("update");
    });
    let optimizer_path = dir.0.clone();
    let optimizer_registry = registry.clone();
    let optimizer = std::thread::spawn(move || {
        let mut db =
            coordinator_engine::open_with(&optimizer_path, optimizer_registry).expect("optimizer");
        db.execute("OPTIMIZE TABLE m").expect("optimize");
    });
    assert_eq!(
        values(&mut setup, "SELECT k FROM m ORDER BY k"),
        ints(&[1, 2, 3])
    );
    release_tx.send(()).unwrap();
    writer.join().unwrap();
    second.join().unwrap();
    updater.join().unwrap();
    optimizer.join().unwrap();
    drop(setup);
    let mut db = open();
    assert_eq!(
        values(&mut db, "SELECT k FROM m ORDER BY k"),
        ints(&[1, 2, 5, 6, 7, 30])
    );
    let recovered = gate.recovered.lock().unwrap().clone().unwrap();
    assert_eq!((recovered.commit, recovered.next_block), (6, 4));
    assert_eq!(
        recovered
            .blocks
            .iter()
            .map(|block| (block.id, block.rows, block.removed.len()))
            .collect::<Vec<_>>(),
        [(1, 3, 0), (2, 2, 0), (3, 1, 0)]
    );
}

#[test]
fn background_sparse_rewrite_is_in_the_next_journal() {
    let dir = Dir::new();
    let state = Arc::new(State::default());
    let mut db = observed_open(&dir, &state);
    run(
        &mut db,
        &[
            "CREATE TABLE m(k Int64) ENGINE = MemoryStore",
            "INSERT INTO m VALUES (1), (2), (3), (4)",
            "ALTER TABLE m DELETE WHERE k <= 2",
        ],
    );
    let deadline = std::time::Instant::now() + WAIT;
    while *state.rewritten.lock().unwrap() == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "no background rewrite"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    drop(db);
    let mut db = observed_open(&dir, &state);
    let recovered = state.recovery("m");
    assert_eq!(recovered.blocks.len(), 1);
    assert!(recovered.blocks[0].removed.is_empty());
    assert_eq!(recovered.blocks[0].rows, 2);
    assert_eq!(values(&mut db, "SELECT k FROM m ORDER BY k"), ints(&[3, 4]));
}

#[test]
fn byte_cap_settings_trim_is_one_recoverable_delta() {
    let dir = Dir::new();
    let state = Arc::new(State::default());
    let mut db = observed_open(&dir, &state);
    run(
        &mut db,
        &[
            "CREATE TABLE m(k Int64) ENGINE = MemoryStore",
            "INSERT INTO m VALUES (1)",
            "INSERT INTO m VALUES (2)",
            "INSERT INTO m VALUES (3)",
            "INSERT INTO m VALUES (4)",
            "ALTER TABLE m MODIFY SETTING max_bytes = 512",
        ],
    );
    assert_eq!(values(&mut db, "SELECT k FROM m"), ints(&[3, 4]));
    drop(db);
    let mut db = observed_open(&dir, &state);
    let recovered = state.recovery("m");
    assert_eq!(recovered.commit, 5);
    assert_eq!(recovered.next_block, 5);
    assert_eq!(
        recovered
            .blocks
            .iter()
            .map(|block| block.id)
            .collect::<Vec<_>>(),
        [3, 4]
    );
    assert_eq!(values(&mut db, "SELECT k FROM m"), ints(&[3, 4]));
}

#[test]
fn temporary_and_in_memory_tables_have_no_persistent_paths() {
    let dir = Dir::new();
    let mut db = dir.open();
    run(
        &mut db,
        &[
            "CREATE TEMPORARY TABLE session(k Int64) ENGINE = MemoryStore",
            "INSERT INTO session VALUES (1)",
        ],
    );
    assert_eq!(
        values(
            &mut db,
            "SELECT length(data_directories) FROM system.table_catalog WHERE is_session_scoped"
        ),
        [[Value::UInt64(0)]]
    );
    assert!(test_paths::table_directories(&dir.0).is_empty());
    drop(db);

    let mut memory = coordinator_engine::open_in_memory().expect("in memory");
    run(
        &mut memory,
        &[
            "CREATE TABLE m(k Int64) ENGINE = MemoryStore",
            "INSERT INTO m VALUES (2)",
        ],
    );
    assert_eq!(
        values(
            &mut memory,
            "SELECT length(data_directories) FROM system.table_catalog WHERE object_name = 'm'"
        ),
        [[Value::UInt64(0)]]
    );
    assert!(test_paths::table_directories(&dir.0).is_empty());
}

#[test]
fn writes_scans_and_sparse_rewrite_continue_during_snapshot_serialization() {
    let dir = Dir::new();
    let state = Arc::new(State::default());
    let mut db = observed_open(&dir, &state);
    run(
        &mut db,
        &[
            "CREATE TABLE m(k Int64) ENGINE = MemoryStore",
            "INSERT INTO m VALUES (1), (2)",
            "INSERT INTO m VALUES (3), (4)",
        ],
    );
    let (entered_tx, entered) = mpsc::channel();
    let (release_tx, release) = mpsc::channel();
    *state.snapshot.lock().unwrap() = Some((entered_tx, release));
    let path = dir.0.clone();
    let observer = state.clone();
    let optimizer = std::thread::spawn(move || {
        let mut db = coordinator_engine::open_with(&path, observed_registry(&observer))
            .expect("optimizer connection");
        db.execute("OPTIMIZE TABLE m").expect("snapshot");
    });
    entered.recv_timeout(WAIT).expect("snapshot started");
    run(
        &mut db,
        &[
            "INSERT INTO m VALUES (5)",
            "ALTER TABLE m UPDATE k = 30 WHERE k = 3",
            "ALTER TABLE m DELETE WHERE k = 2",
        ],
    );
    assert_eq!(
        values(&mut db, "SELECT k FROM m ORDER BY k"),
        ints(&[1, 4, 5, 30])
    );
    let deadline = std::time::Instant::now() + WAIT;
    while *state.rewritten.lock().unwrap() == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "no concurrent sparse rewrite"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    release_tx.send(()).unwrap();
    optimizer.join().unwrap();
    db.execute("OPTIMIZE TABLE m FINAL")
        .expect("repeated snapshot");
    drop(db);

    let mut db = observed_open(&dir, &state);
    assert_eq!(
        values(&mut db, "SELECT k FROM m ORDER BY k"),
        ints(&[1, 4, 5, 30])
    );
    let table = test_paths::table_path(&mut db, &dir.0, "m");
    assert!(!table.join("memory.bin.tmp").exists());
    db.execute("OPTIMIZE TABLE m").expect("snapshot alone");
    drop(db);
    let mut db = observed_open(&dir, &state);
    assert_eq!(
        values(&mut db, "SELECT k FROM m ORDER BY k"),
        ints(&[1, 4, 5, 30])
    );
}
