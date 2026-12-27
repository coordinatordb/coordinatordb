/*! MemoryStore snapshots survive concurrent publication, mutation, cap changes and table removal. */

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use coordinator::ErrorCode;
use coordinator_engine::{Engine, EngineRegistry, builtin_registry};
use coordinator_storage_columnstore::{ColumnStoreEngine, Observer};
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

struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "coordinator_memory_transactions_{}_{n}",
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
    reached: Sender<()>,
    release: Receiver<()>,
}

#[derive(Default)]
struct Gate {
    armed: Mutex<Option<Armed>>,
}

impl Observer for Gate {
    fn columns_read(&self, table: &str, _positions: &[usize]) {
        if table != "g" {
            return;
        }
        let armed = self.armed.lock().unwrap().take();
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
        let builtin = builtin_registry();
        let mut registry = EngineRegistry::new();
        registry
            .register(Arc::new(ColumnStoreEngine::with_observer(
                Arc::clone(&gate) as Arc<dyn Observer>,
            )))
            .expect("one ColumnStore engine");
        registry
            .register(Arc::clone(builtin.engine("MemoryStore").expect("built in")))
            .expect("one MemoryStore engine");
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

    fn while_held<T: Send>(
        &self,
        statement: impl FnOnce(&mut Box<dyn Engine>) -> T + Send,
        during: impl FnOnce(),
    ) -> T {
        let (reached_tx, reached) = mpsc::channel();
        let (release, release_rx) = mpsc::channel();
        *self.gate.armed.lock().unwrap() = Some(Armed {
            reached: reached_tx,
            release: release_rx,
        });
        std::thread::scope(|scope| {
            let running = scope.spawn(|| statement(&mut self.open()));
            reached
                .recv_timeout(WAIT)
                .expect("the statement reaches the gate");
            during();
            let _ = release.send(());
            running.join().expect("the held statement")
        })
    }

    fn start(&self, sql: &str) -> Receiver<Result<(), ErrorCode>> {
        let (path, registry, sql) = (
            self.dir.0.clone(),
            Arc::clone(&self.registry),
            sql.to_string(),
        );
        let (ended, outcome) = mpsc::channel();
        std::thread::spawn(move || {
            let mut db = coordinator_engine::open_with(&path, registry).expect("open on disk");
            let _ = ended.send(db.execute(&sql).map(|_| ()).map_err(|e| e.error_code()));
        });
        outcome
    }
}

#[track_caller]
fn ends(outcome: &Receiver<Result<(), ErrorCode>>, sql: &str) {
    assert_eq!(outcome.recv_timeout(WAIT), Ok(Ok(())), "{sql}");
}

const GATE_TABLE: &str = "CREATE TABLE g(k Int64) ENGINE = ColumnStore ORDER BY k";

fn read_then_hold(table: &str) -> String {
    format!(
        "SELECT (SELECT count() FROM {table}), (SELECT count() FROM g), \
         (SELECT count() FROM {table}), (SELECT min(k) FROM {table}), (SELECT max(k) FROM {table})"
    )
}

#[test]
fn two_connections_see_all_of_a_statement_or_none_of_it() {
    {
        let mode = "native";
        let db = Gated::new();
        let mut a = db.open();
        run(
            &mut a,
            &[
                GATE_TABLE,
                "CREATE TABLE m(k Int64,  v String) ENGINE = MemoryStore",
                "INSERT INTO g VALUES (4)",
            ],
        );
        let mut b = db.open();
        run(&mut a, &["INSERT INTO m VALUES (1, 'a'), (2, 'b')"]);
        assert_eq!(rows(&mut b, "SELECT k, v FROM m"), ["1|a", "2|b"], "{mode}");
        let both_read = |a: &mut Box<dyn Engine>, b: &mut Box<dyn Engine>, want: &[&str]| {
            for connection in [a, b] {
                assert_eq!(
                    rows(connection, "SELECT k, v FROM m ORDER BY k"),
                    want,
                    "{mode}"
                );
                assert_eq!(
                    rows(connection, "SELECT count() FROM m"),
                    [want.len().to_string()],
                    "{mode}"
                );
            }
        };
        let insert = "INSERT INTO m SELECT 3, 'c' UNION ALL SELECT k, 'd' FROM g";
        db.while_held(
            |c| run(c, &[insert]),
            || both_read(&mut a, &mut b, &["1|a", "2|b"]),
        );
        both_read(&mut a, &mut b, &["1|a", "2|b", "3|c", "4|d"]);
        let update = "ALTER TABLE m UPDATE v = 'z' WHERE k = 3 OR k IN (SELECT k FROM g)";
        db.while_held(
            |c| run(c, &[update]),
            || both_read(&mut a, &mut b, &["1|a", "2|b", "3|c", "4|d"]),
        );
        both_read(&mut a, &mut b, &["1|a", "2|b", "3|z", "4|z"]);
        let delete = "ALTER TABLE m DELETE WHERE k = 1 OR k IN (SELECT k FROM g)";
        db.while_held(
            |c| run(c, &[delete]),
            || both_read(&mut a, &mut b, &["1|a", "2|b", "3|z", "4|z"]),
        );
        both_read(&mut a, &mut b, &["2|b", "3|z"]);

        run(
            &mut b,
            &[
                "ALTER TABLE m UPDATE v = 'y' WHERE k = 3",
                "INSERT INTO m VALUES (5, 'e')",
            ],
        );
        both_read(&mut a, &mut b, &["2|b", "3|y", "5|e"]);
    }
}

#[test]
fn a_reader_keeps_its_snapshot_to_its_end() {
    {
        let mode = "native";
        let db = Gated::new();
        let mut writer = db.open();
        run(
            &mut writer,
            &[
                GATE_TABLE,
                "CREATE TABLE m(k Int64) ENGINE = MemoryStore",
                "INSERT INTO m VALUES (1), (2)",
            ],
        );
        let seen = db.while_held(
            |c| rows(c, &read_then_hold("m")),
            || {
                run(
                    &mut writer,
                    &[
                        "INSERT INTO m VALUES (3)",
                        "ALTER TABLE m DELETE WHERE k = 1",
                    ],
                );
                assert_eq!(rows(&mut writer, "SELECT k FROM m"), ["2", "3"], "{mode}");
            },
        );

        assert_eq!(seen, ["2|0|2|1|2"], "{mode}");
        assert_eq!(rows(&mut writer, "SELECT k FROM m"), ["2", "3"], "{mode}");
    }
}

#[test]
fn a_statement_takes_each_table_at_its_first_read() {
    {
        let mode = "native";
        let db = Gated::new();
        let mut writer = db.open();
        run(
            &mut writer,
            &[
                GATE_TABLE,
                "CREATE TABLE m(k Int64) ENGINE = MemoryStore",
                "CREATE TABLE n(k Int64) ENGINE = MemoryStore",
                "INSERT INTO m VALUES (1), (2)",
                "INSERT INTO n VALUES (1), (2)",
            ],
        );
        let read = "SELECT (SELECT count() FROM m), (SELECT count() FROM g), (SELECT count() FROM n), \
                    (SELECT min(k) FROM n), (SELECT max(k) FROM n), (SELECT count() FROM m), (SELECT max(k) FROM m)";
        let seen = db.while_held(
            |c| rows(c, read),
            || {
                run(
                    &mut writer,
                    &[
                        "INSERT INTO m VALUES (3)",
                        "INSERT INTO n VALUES (3)",
                        "ALTER TABLE n DELETE WHERE k = 1",
                    ],
                );
            },
        );

        assert_eq!(seen, ["2|0|2|2|3|2|2"], "{mode}");
    }
}

#[test]
fn a_statement_writes_from_every_commit_before_it() {
    let dir = Dir::new();
    let mut a = dir.open();
    let mut b = dir.open();
    run(
        &mut a,
        &[
            "CREATE TABLE m(k Int64) ENGINE = MemoryStore",
            "INSERT INTO m VALUES (1)",
        ],
    );
    assert_eq!(rows(&mut b, "SELECT k FROM m"), ["1"]);
    run(&mut a, &["INSERT INTO m VALUES (2)"]);
    run(&mut b, &["INSERT INTO m VALUES (3)"]);
    run(&mut a, &["INSERT INTO m VALUES (4)"]);
    run(&mut b, &["ALTER TABLE m DELETE WHERE k = 1"]);
    assert_eq!(rows(&mut a, "SELECT k FROM m"), ["2", "3", "4"]);
    assert_eq!(rows(&mut b, "SELECT count() FROM m"), ["3"]);
}

#[test]
fn inserts_run_side_by_side_and_a_mutation_applies_to_what_it_finds() {
    {
        let mode = "native";
        let db = Gated::new();
        let mut a = db.open();
        run(
            &mut a,
            &[
                GATE_TABLE,
                "CREATE TABLE m(k Int64,  v String) ENGINE = MemoryStore",
                "CREATE TABLE n(k Int64) ENGINE = MemoryStore",
                "INSERT INTO g VALUES (1)",
            ],
        );
        let mut b = db.open();

        db.while_held(
            |c| run(c, &["INSERT INTO m SELECT k, 'first' FROM g"]),
            || {
                db.while_held(
                    |c| run(c, &["INSERT INTO m SELECT k + 1, 'second' FROM g"]),
                    || {
                        assert_eq!(rows(&mut a, "SELECT count() FROM m"), ["0"], "{mode}");
                        run(&mut b, &["INSERT INTO m VALUES (3, 'third')"]);
                        assert_eq!(rows(&mut a, "SELECT k FROM m"), ["3"], "{mode}");
                    },
                );
                assert_eq!(rows(&mut a, "SELECT k FROM m"), ["3", "2"], "{mode}");
            },
        );

        assert_eq!(
            rows(&mut a, "SELECT k, v FROM m"),
            ["3|third", "2|second", "1|first"],
            "{mode}"
        );

        let second = "ALTER TABLE m DELETE WHERE k = 2";
        db.while_held(
            |c| run(c, &["ALTER TABLE m DELETE WHERE k IN (SELECT k FROM g)"]),
            || {
                ends(&db.start(second), second);
                assert_eq!(
                    rows(&mut a, "SELECT k FROM m ORDER BY k"),
                    ["1", "3"],
                    "{mode}"
                );
                run(&mut b, &["INSERT INTO m VALUES (4, 'fourth')"]);
                assert_eq!(
                    rows(&mut a, "SELECT k FROM m ORDER BY k"),
                    ["1", "3", "4"],
                    "{mode}"
                );
            },
        );
        assert_eq!(
            rows(&mut a, "SELECT k, v FROM m ORDER BY k"),
            ["3|third", "4|fourth"],
            "{mode}"
        );

        let second = "ALTER TABLE m UPDATE k = k + 100 WHERE k = 3";
        db.while_held(
            |c| {
                run(
                    c,
                    &["ALTER TABLE m DELETE WHERE k IN (SELECT k + 102 FROM g)"],
                )
            },
            || {
                ends(&db.start(second), second);
                assert_eq!(
                    rows(&mut a, "SELECT k FROM m ORDER BY k"),
                    ["4", "103"],
                    "{mode}"
                );
            },
        );
        assert_eq!(rows(&mut a, "SELECT k FROM m"), ["4"], "{mode}");

        fails(
            &mut a,
            "INSERT INTO n VALUES (1), (2 % 0)",
            ErrorCode::IllegalDivision,
        );
        run(&mut b, &["INSERT INTO n VALUES (2), (3)"]);
        assert_eq!(rows(&mut a, "SELECT k FROM n"), ["2", "3"], "{mode}");
        fails(
            &mut a,
            "ALTER TABLE n DELETE WHERE 1 % (k - 3) = 1",
            ErrorCode::IllegalDivision,
        );
        let after = "ALTER TABLE n DELETE WHERE k = 2";
        ends(&db.start(after), after);
        assert_eq!(rows(&mut a, "SELECT k FROM n"), ["3"], "{mode}");
    }
}

#[test]
fn a_reader_sees_the_dropped_blocks_to_its_end() {
    let db = Gated::new();
    let mut writer = db.open();
    run(
        &mut writer,
        &[
            GATE_TABLE,
            "CREATE TABLE m(k Int64) ENGINE = MemoryStore SETTINGS max_rows = 2",
            "INSERT INTO m VALUES (1), (2)",
        ],
    );
    let seen = db.while_held(
        |c| rows(c, &read_then_hold("m")),
        || {
            run(&mut writer, &["INSERT INTO m VALUES (3)"]);
            assert_eq!(rows(&mut writer, "SELECT k FROM m"), ["3"]);
        },
    );
    assert_eq!(seen, ["2|0|2|1|2"]);
    assert_eq!(rows(&mut writer, "SELECT k FROM m"), ["3"]);
}

#[test]
fn lowering_a_cap_publishes_without_waiting_for_an_existing_reader() {
    let db = Gated::new();
    let mut writer = db.open();
    run(
        &mut writer,
        &[
            GATE_TABLE,
            "CREATE TABLE m(k Int64) ENGINE = MemoryStore SETTINGS max_rows = 100",
        ],
    );
    let block = |from: u32| {
        let values: Vec<String> = (from..from + 10).map(|k| format!("({k})")).collect();
        format!("INSERT INTO m VALUES {}", values.join(", "))
    };
    for from in 0..5 {
        run(&mut writer, &[&block(from * 10)]);
    }
    let seen = db.while_held(
        |c| rows(c, &read_then_hold("m")),
        || {
            run(&mut writer, &["ALTER TABLE m MODIFY SETTING max_rows = 10"]);
            assert_eq!(
                rows(&mut writer, "SELECT count(), min(k) FROM m"),
                ["10|40"]
            );
        },
    );
    assert_eq!(seen, ["50|0|50|0|49"]);
    run(&mut writer, &[&block(50)]);
    assert_eq!(
        rows(&mut writer, "SELECT count(), min(k) FROM m"),
        ["10|50"]
    );
}

#[test]
fn a_failed_statement_leaves_nothing() {
    let mut db = coordinator_engine::open_in_memory().expect("open in memory");
    run(
        &mut db,
        &[
            "CREATE TABLE m(k Int64, v Int64, CONSTRAINT check_0 CHECK (v < 10)) ENGINE = MemoryStore",
            "INSERT INTO m VALUES (1, 1), (2, 2), (4, 4)",
        ],
    );
    let all = ["1|1", "2|2", "4|4"];

    fails(
        &mut db,
        "INSERT INTO m VALUES (5, 5), (6, 60)",
        ErrorCode::CheckViolation,
    );
    assert_eq!(rows(&mut db, "SELECT k, v FROM m"), all);
    fails(
        &mut db,
        "ALTER TABLE m UPDATE v = 1 % (k - 4) WHERE 1",
        ErrorCode::IllegalDivision,
    );
    assert_eq!(rows(&mut db, "SELECT k, v FROM m ORDER BY k"), all);
    fails(
        &mut db,
        "ALTER TABLE m DELETE WHERE 1 % (k - 4) = 1",
        ErrorCode::IllegalDivision,
    );
    assert_eq!(rows(&mut db, "SELECT k, v FROM m ORDER BY k"), all);
    assert_eq!(rows(&mut db, "SELECT count() FROM m"), ["3"]);

    run(&mut db, &["ALTER TABLE m UPDATE v = v + 1 WHERE k > 1"]);
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM m ORDER BY k"),
        ["1|1", "2|3", "4|5"]
    );

    run(&mut db, &["ALTER TABLE m UPDATE v = v * 5 WHERE 1"]);
    assert_eq!(
        rows(&mut db, "SELECT k, v FROM m ORDER BY k"),
        ["1|5", "2|15", "4|25"]
    );
}

#[test]
fn a_database_opened_again_restores_the_table() {
    let dir = Dir::new();
    let mut a = dir.open();
    let mut b = dir.open();
    let create = "CREATE TABLE m(k Int64) ENGINE = MemoryStore SETTINGS max_rows = 5";
    run(&mut a, &[create, "INSERT INTO m VALUES (1), (2)"]);

    drop(a);
    assert_eq!(rows(&mut b, "SELECT k FROM m"), ["1", "2"]);
    let mut c = dir.open();
    assert_eq!(rows(&mut c, "SELECT count() FROM m"), ["2"]);
    drop((b, c));
    let mut d = dir.open();
    assert_eq!(rows(&mut d, "SELECT k FROM m"), ["1", "2"]);
    assert_eq!(
        rows(
            &mut d,
            "SELECT engine_clause FROM system.table_catalog WHERE database_name = 'default' AND object_name = 'm'"
        ),
        ["MemoryStore SETTINGS max_rows = 5"]
    );
    run(&mut d, &["INSERT INTO m VALUES (3)"]);
    assert_eq!(rows(&mut d, "SELECT k FROM m"), ["1", "2", "3"]);

    assert_eq!(
        rows(
            &mut d,
            "SELECT length(data_directories) FROM system.table_catalog WHERE database_name = 'default' AND object_name = 'm'"
        ),
        ["1"]
    );
}

#[test]
fn temporary_and_in_memory_tables_are_their_connections() {
    let dir = Dir::new();
    let mut a = dir.open();
    let mut b = dir.open();
    run(
        &mut a,
        &[
            "CREATE TEMPORARY TABLE tt(k Int64) ENGINE = MemoryStore",
            "INSERT INTO tt VALUES (1)",
        ],
    );
    assert_eq!(rows(&mut a, "SELECT k FROM tt"), ["1"]);
    fails(&mut b, "SELECT k FROM tt", ErrorCode::UnknownTable);
    let mut memory = coordinator_engine::open_in_memory().expect("open in memory");
    let mut other = coordinator_engine::open_in_memory().expect("open in memory");
    run(
        &mut memory,
        &[
            "CREATE TABLE m(k Int64) ENGINE = MemoryStore",
            "INSERT INTO m VALUES (1)",
        ],
    );
    run(
        &mut other,
        &["CREATE TABLE m(k Int64) ENGINE = MemoryStore"],
    );
    assert_eq!(rows(&mut other, "SELECT count() FROM m"), ["0"]);
    assert_eq!(rows(&mut memory, "SELECT count() FROM m"), ["1"]);
}

#[test]
fn a_table_created_after_a_failed_create_starts_empty() {
    let mut db = coordinator_engine::open_in_memory().expect("open in memory");
    run(
        &mut db,
        &[
            "CREATE TABLE source(k Int64) ENGINE = MemoryStore",
            "INSERT INTO source VALUES (1), (2), (3)",
        ],
    );

    fails(
        &mut db,
        "CREATE TABLE m ENGINE = MemoryStore AS SELECT k, 1 % (k - 2) AS z FROM source",
        ErrorCode::IllegalDivision,
    );
    fails(&mut db, "SELECT * FROM m", ErrorCode::UnknownTable);
    run(
        &mut db,
        &[
            "CREATE TABLE m(v String,  k Int64) ENGINE = MemoryStore",
            "INSERT INTO m VALUES ('a', 2)",
        ],
    );
    assert_eq!(rows(&mut db, "SELECT v, k FROM m"), ["a|2"]);
    assert_eq!(rows(&mut db, "SELECT count() FROM m"), ["1"]);

    fails(
        &mut db,
        "CREATE TABLE n ENGINE = MemoryStore AS SELECT k, 1 % (k - 3) AS z FROM source",
        ErrorCode::IllegalDivision,
    );
    run(
        &mut db,
        &[
            "CREATE TABLE n(s String) ENGINE = MemoryStore",
            "INSERT INTO n VALUES ('x')",
        ],
    );
    assert_eq!(rows(&mut db, "SELECT s FROM n"), ["x"]);
}

#[test]
fn drop_rename_and_create_as_select() {
    let db = Gated::new();
    let mut writer = db.open();

    let mut other = db.open();
    run(
        &mut writer,
        &[
            GATE_TABLE,
            "CREATE TABLE m(k Int64,  v String) ENGINE = MemoryStore",
            "INSERT INTO m VALUES (1, 'a'), (2, 'b')",
        ],
    );

    run(&mut writer, &["RENAME TABLE m TO u"]);
    assert_eq!(rows(&mut other, "SELECT k, v FROM u"), ["1|a", "2|b"]);
    run(
        &mut writer,
        &[
            "CREATE TABLE c ENGINE = MemoryStore AS SELECT k * 10 AS k, v FROM u",
            "INSERT INTO c VALUES (5, 'c')",
        ],
    );
    assert_eq!(
        rows(&mut other, "SELECT k, v FROM c"),
        ["10|a", "20|b", "5|c"]
    );

    let seen = db.while_held(
        |c| rows(c, &read_then_hold("u")),
        || {
            run(&mut writer, &["DROP TABLE u"]);
            fails(&mut writer, "SELECT * FROM u", ErrorCode::UnknownTable);
        },
    );
    assert_eq!(seen, ["2|0|2|1|2"]);
    fails(&mut other, "SELECT * FROM u", ErrorCode::UnknownTable);

    run(&mut writer, &["INSERT INTO g VALUES (1)"]);
    for statement in [
        "INSERT INTO w SELECT k FROM g",
        "ALTER TABLE w DELETE WHERE k IN (SELECT k FROM g)",
    ] {
        run(
            &mut writer,
            &[
                "CREATE TABLE w(k Int64) ENGINE = MemoryStore",
                "INSERT INTO w VALUES (1)",
            ],
        );
        let ended = db.while_held(
            |c| c.execute(statement).map(|_| ()).map_err(|e| e.error_code()),
            || {
                run(&mut writer, &["DROP TABLE w"]);
            },
        );
        assert_eq!(ended, Err(ErrorCode::UnknownTable), "{statement}");
    }
}
