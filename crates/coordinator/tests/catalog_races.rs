/*! DDL revalidates the named table under the catalog lock before preparing durable column work. */

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use coordinator_engine::{Engine, EngineRegistry, builtin_registry};
use coordinator_storage_mergecolumns::{MergeColumnsEngine, Observer, Point};
use coordinator_types::Value;

const WAIT: Duration = Duration::from_secs(20);
const CHILD: &str = "COORDINATOR_CATALOG_RACE_DIRECTORY";

struct Dir(PathBuf);
impl Dir {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "coordinator-catalog-race-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&path);
        Self(path)
    }
}
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Held {
    reached: Sender<()>,
    release: Receiver<()>,
}
#[derive(Default)]
struct Gate {
    held: Mutex<Option<Held>>,
    crash_after_catalog_commit: AtomicBool,
}
impl Observer for Gate {
    fn reached(&self, table: &str, point: Point) {
        if table != "target" {
            return;
        }
        if point == Point::ColumnDefinitionPrepared {
            let held = self.held.lock().unwrap().take();
            if let Some(held) = held {
                held.reached.send(()).expect("announce prepared definition");
                held.release
                    .recv_timeout(WAIT)
                    .expect("release prepared definition");
            }
        }
        if point == Point::ColumnMutationCatalogCommitted
            && self.crash_after_catalog_commit.load(Ordering::SeqCst)
        {
            eprintln!("catalog-race: committed replacement definition");
            std::process::abort();
        }
    }
}

fn registry(gate: &Arc<Gate>) -> Arc<EngineRegistry> {
    let builtin = builtin_registry();
    let mut registry = EngineRegistry::new();
    registry
        .register(Arc::new(MergeColumnsEngine::with_observer(gate.clone())))
        .expect("MergeColumns");
    registry
        .register(Arc::clone(builtin.engine("Memory").unwrap()))
        .expect("Memory");
    registry
        .set_default("MergeColumns")
        .expect("default engine");
    Arc::new(registry)
}
fn open(path: &Path, registry: &Arc<EngineRegistry>) -> Box<dyn Engine> {
    let mut db = coordinator_engine::open_with(path, registry.clone()).expect("open directory");
    db.execute("SET wait_for_mutations = 2")
        .expect("synchronous mutations");
    db
}
fn run(db: &mut Box<dyn Engine>, sql: &str) {
    db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}
fn rows(db: &mut Box<dyn Engine>, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}")).rows
}
fn fixture(db: &mut Box<dyn Engine>) {
    run(db, "CREATE DATABASE first_db; CREATE DATABASE second_db");
    for (database, number, value) in [("first_db", 1, "first"), ("second_db", 2, "second")] {
        run(
            db,
            &format!("CREATE TABLE {database}.target(k Int64, v String) ORDER BY k"),
        );
        run(
            db,
            &format!("INSERT INTO {database}.target VALUES ({number}, '{value}')"),
        );
    }
}
fn uuid(db: &mut Box<dyn Engine>, database: &str, table: &str) -> Value {
    rows(
        db,
        &format!(
            "SELECT uuid FROM system.table_catalog WHERE database_name = '{database}' AND object_name = '{table}'"
        ),
    )[0][0]
        .clone()
}
fn race(
    path: &Path,
    registry: &Arc<EngineRegistry>,
    gate: &Arc<Gate>,
    during: impl FnOnce(&mut Box<dyn Engine>),
) {
    let (reached, prepared) = mpsc::channel();
    let (release, released) = mpsc::channel();
    *gate.held.lock().unwrap() = Some(Held {
        reached,
        release: released,
    });
    std::thread::scope(|scope| {
        let alter = scope.spawn(|| {
            let mut db = open(path, registry);
            run(&mut db, "USE first_db");
            run(&mut db, "CHANGE TABLE target RENAME COLUMN v TO w");
        });
        prepared
            .recv_timeout(WAIT)
            .expect("DDL prepares its original definition");
        let mut other = open(path, registry);
        run(&mut other, "USE second_db");
        during(&mut other);
        release.send(()).expect("resume prepared DDL");
        alter.join().expect("DDL thread");
    });
}

#[test]
fn a_reprepared_column_change_keeps_the_concurrent_definition_and_other_database() {
    let dir = Dir::new();
    let gate = Arc::new(Gate::default());
    let registry = registry(&gate);
    let mut db = open(&dir.0, &registry);
    fixture(&mut db);
    let first = uuid(&mut db, "first_db", "target");
    let second = uuid(&mut db, "second_db", "target");
    race(&dir.0, &registry, &gate, |other| {
        run(
            other,
            "CHANGE TABLE first_db.target ADD COLUMN extra UInt64 DEFAULT 7",
        );
    });
    assert_eq!(uuid(&mut db, "first_db", "target"), first);
    assert_eq!(uuid(&mut db, "second_db", "target"), second);
    assert_eq!(
        rows(&mut db, "SELECT k, w, extra FROM first_db.target"),
        [vec![
            Value::Int64(1),
            Value::string("first"),
            Value::UInt64(7)
        ]]
    );
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM second_db.target"),
        [vec![Value::Int64(2), Value::string("second")]]
    );
    drop(db);
    let mut db = open(&dir.0, &registry);
    assert_eq!(
        rows(&mut db, "SELECT k, w, extra FROM first_db.target"),
        [vec![
            Value::Int64(1),
            Value::string("first"),
            Value::UInt64(7)
        ]]
    );
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM second_db.target"),
        [vec![Value::Int64(2), Value::string("second")]]
    );
}

#[test]
fn a_retargeted_column_change_uses_the_current_uuid_under_the_name() {
    let dir = Dir::new();
    let gate = Arc::new(Gate::default());
    let registry = registry(&gate);
    let mut db = open(&dir.0, &registry);
    fixture(&mut db);
    let first = uuid(&mut db, "first_db", "target");
    let second = uuid(&mut db, "second_db", "target");
    race(&dir.0, &registry, &gate, |other| {
        run(other, "RENAME TABLE first_db.target TO first_db.original");
        run(other, "RENAME TABLE second_db.target TO first_db.target");
    });
    assert_eq!(uuid(&mut db, "first_db", "target"), second);
    assert_eq!(uuid(&mut db, "first_db", "original"), first);
    assert_eq!(
        rows(&mut db, "SELECT k, w FROM first_db.target"),
        [vec![Value::Int64(2), Value::string("second")]]
    );
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM first_db.original"),
        [vec![Value::Int64(1), Value::string("first")]]
    );
}

#[test]
fn a_crash_after_retargeted_catalog_commit_recovers_only_the_actual_uuid() {
    let dir = Dir::new();
    let mut db = coordinator_engine::open(&dir.0).expect("open directory");
    fixture(&mut db);
    let first = uuid(&mut db, "first_db", "target");
    let second = uuid(&mut db, "second_db", "target");
    drop(db);
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "retargeted_catalog_child",
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD, &dir.0)
        .output()
        .expect("run crash child");
    assert!(!output.status.success(), "child did not crash");
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("catalog-race: committed replacement definition"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let mut db = coordinator_engine::open(&dir.0).expect("recover directory");
    let deadline = Instant::now() + WAIT;
    while rows(
        &mut db,
        "SELECT count() FROM system.table_changes WHERE is_complete = 0",
    ) != [vec![Value::UInt64(0)]]
    {
        assert!(
            Instant::now() < deadline,
            "recovered column mutation did not finish"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(uuid(&mut db, "first_db", "target"), second);
    assert_eq!(uuid(&mut db, "first_db", "original"), first);
    assert_eq!(
        rows(&mut db, "SELECT k, w FROM first_db.target"),
        [vec![Value::Int64(2), Value::string("second")]]
    );
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM first_db.original"),
        [vec![Value::Int64(1), Value::string("first")]]
    );
}

#[test]
#[ignore = "invoked by the parent test as a crash subprocess"]
fn retargeted_catalog_child() {
    let Some(path) = std::env::var_os(CHILD) else {
        return;
    };
    let gate = Arc::new(Gate::default());
    let registry = registry(&gate);
    race(Path::new(&path), &registry, &gate, |other| {
        run(other, "RENAME TABLE first_db.target TO first_db.original");
        run(other, "RENAME TABLE second_db.target TO first_db.target");
        gate.crash_after_catalog_commit
            .store(true, Ordering::SeqCst);
    });
    panic!("catalog commit crash point was not reached");
}
