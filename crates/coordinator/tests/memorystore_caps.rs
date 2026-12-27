/*!
 * The caps of a `MemoryStore` table (Phase 4): `min/max_rows` and `min/max_bytes`
 * drop the oldest blocks while respecting the minimum retained size.
 * `ALTER TABLE ... MODIFY SETTING` trims at once; refused settings change neither
 * the rows nor the caps. An `INSERT` is capped once, when it ends, and never drops
 * its own block, while a statement that inserts no row drops nothing.
 */

use std::sync::{Arc, Mutex};

use coordinator::ErrorCode;
use coordinator_engine::{Engine, EngineRegistry, builtin_registry};
use coordinator_storage_memorystore::{MemoryStoreEngine, Observer};
use coordinator_types::Value;

/** The rows and bytes each version published left each table with, in order. */
#[derive(Default)]
struct Sizes(Mutex<Vec<(String, u64, u64)>>);

impl Observer for Sizes {
    fn published(&self, table: &str, rows: u64, bytes: u64) {
        self.0
            .lock()
            .unwrap()
            .push((table.to_string(), rows, bytes));
    }
}

impl Sizes {
    /** The rows and bytes of the last version published of `table`. */
    fn last(&self, table: &str) -> (u64, u64) {
        let sizes = self.0.lock().unwrap();
        let (_, rows, bytes) = sizes
            .iter()
            .rev()
            .find(|(t, _, _)| t == table)
            .expect("a version of the table");
        (*rows, *bytes)
    }
}

/** The built-in registry, with its `MemoryStore` engine reporting to `sizes`. */
fn registry(sizes: &Arc<Sizes>) -> Arc<EngineRegistry> {
    let builtin = builtin_registry();
    let mut registry = EngineRegistry::new();
    registry
        .register(Arc::clone(builtin.engine("ColumnStore").expect("built in")))
        .expect("one ColumnStore engine");
    registry
        .register(Arc::new(MemoryStoreEngine::with_observer(sizes.clone())))
        .expect("one MemoryStore engine");
    Arc::new(registry)
}

/** An in-memory database whose `MemoryStore` engine reports to a new [`Sizes`]. */
fn open() -> (Box<dyn Engine>, Arc<Sizes>) {
    let sizes = Arc::new(Sizes::default());
    let db = coordinator_engine::open_in_memory_with(registry(&sizes)).expect("open in memory");
    (db, sizes)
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

/**
 * Insert `count` consecutive numbers beginning at `start`, for a `count` up to 10000:
 * one statement, so one block. The numbers are a product of
 * 0..99 with itself, since a recursive CTE stops at a depth of 1000.
 */
fn numbers(table: &str, start: u64, count: u64) -> String {
    format!(
        "INSERT INTO {table} WITH RECURSIVE c(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM c WHERE n < 99) \
         SELECT {start} + a.n * 100 + b.n FROM c AS a, c AS b WHERE a.n * 100 + b.n < {count}"
    )
}

#[test]
fn the_byte_cap_example_of_reference() {
    let (mut db, sizes) = open();
    run(
        &mut db,
        &[
            "CREATE TABLE memory (i UInt32) ENGINE = MemoryStore SETTINGS min_bytes = 4096, max_bytes = 16384",
        ],
    );
    // 1. The oldest block is not dropped: the table would fall below min_bytes.
    run(&mut db, &[&numbers("memory", 0, 1600)]);
    assert_eq!(sizes.last("memory"), (1600, 8192));
    // 2. A block that drops nothing.
    run(&mut db, &[&numbers("memory", 1000, 100)]);
    assert_eq!(sizes.last("memory"), (1700, 9216));
    // 3. The oldest block is dropped.
    run(&mut db, &[&numbers("memory", 9000, 1000)]);
    assert_eq!(sizes.last("memory"), (1100, 9216));
    // 4. A very large block drops every older one.
    run(&mut db, &[&numbers("memory", 9000, 10000)]);
    assert_eq!(sizes.last("memory"), (10000, 65536));
    assert_eq!(
        rows(&mut db, "SELECT count(), min(i), max(i) FROM memory"),
        ["10000|9000|18999"]
    );
}

#[test]
fn the_row_cap_example_of_reference() {
    let (mut db, sizes) = open();
    run(
        &mut db,
        &[
            "CREATE TABLE memory (i UInt32) ENGINE = MemoryStore SETTINGS min_rows = 4000, max_rows = 10000",
        ],
    );
    run(&mut db, &[&numbers("memory", 0, 1600)]);
    assert_eq!(sizes.last("memory"), (1600, 8192));
    run(&mut db, &[&numbers("memory", 1000, 100)]);
    assert_eq!(sizes.last("memory"), (1700, 9216));
    run(&mut db, &[&numbers("memory", 9000, 1000)]);
    assert_eq!(sizes.last("memory"), (2700, 17408));
    run(&mut db, &[&numbers("memory", 9000, 10000)]);
    assert_eq!(sizes.last("memory"), (10000, 65536));
    assert_eq!(rows(&mut db, "SELECT count() FROM memory"), ["10000"]);
}

#[test]
fn modify_setting_trims_as_reference() {
    let (mut db, sizes) = open();
    run(&mut db, &["CREATE TABLE m (i UInt32) ENGINE = MemoryStore"]);
    for (start, count) in [(0, 100), (100, 200), (300, 300)] {
        run(&mut db, &[&numbers("m", start, count)]);
    }
    assert_eq!(sizes.last("m"), (600, 1024 + 1024 + 2048));
    // A cap that was off trims at once, oldest block first.
    run(&mut db, &["ALTER TABLE m MODIFY SETTING max_rows = 500"]);
    assert_eq!(sizes.last("m"), (500, 3072));
    assert_eq!(rows(&mut db, "SELECT min(i) FROM m"), ["100"]);
    // A raised cap trims nothing; a lower bound stops the trim.
    run(&mut db, &["ALTER TABLE m MODIFY SETTING max_rows = 1000"]);
    assert_eq!(rows(&mut db, "SELECT count() FROM m"), ["500"]);
    run(
        &mut db,
        &["ALTER TABLE m MODIFY SETTING max_rows = 100, min_rows = 50"],
    );
    assert_eq!(
        rows(&mut db, "SELECT count() FROM m"),
        ["300"],
        "dropping the last block would leave 0 < 50 rows"
    );
    // The newest block goes too when nothing holds it back.
    run(&mut db, &["ALTER TABLE m MODIFY SETTING min_rows = 0"]);
    assert_eq!(rows(&mut db, "SELECT count() FROM m"), ["0"]);
    assert_eq!(sizes.last("m"), (0, 0));
    // An ALTER whose settings are refused keeps the rows and the old caps: the cap it names
    // first trims nothing.
    run(&mut db, &[&numbers("m", 0, 50)]);
    let err = db
        .execute("ALTER TABLE m MODIFY SETTING max_rows = 10, min_rows = 20")
        .expect_err("min above max");
    assert_eq!(err.error_code(), ErrorCode::SettingConstraintViolation);
    assert_eq!(rows(&mut db, "SELECT count() FROM m"), ["50"]);
    assert_eq!(
        rows(
            &mut db,
            "SELECT engine_clause FROM system.table_catalog WHERE database_name = 'default' AND object_name = 'm'"
        ),
        ["MemoryStore SETTINGS max_rows = 100, min_rows = 0"]
    );
}

/** A statement that writes no row publishes no version, and caps nothing. */
#[test]
fn a_statement_that_writes_no_row_publishes_nothing() {
    let (mut db, sizes) = open();
    run(
        &mut db,
        &[
            "CREATE TABLE m (i UInt32) ENGINE = MemoryStore",
            &numbers("m", 0, 10),
        ],
    );
    let published = sizes.0.lock().unwrap().len();
    run(&mut db, &["INSERT INTO m SELECT 1 WHERE 0"]);
    assert_eq!(sizes.0.lock().unwrap().len(), published);
    // A mutation that reaches no row makes no version.
    run(
        &mut db,
        &[
            "ALTER TABLE m DELETE WHERE i > 100",
            "ALTER TABLE m UPDATE i = 0 WHERE i > 100",
        ],
    );
    assert_eq!(sizes.0.lock().unwrap().len(), published);
    assert_eq!(rows(&mut db, "SELECT count() FROM m"), ["10"]);
}

#[test]
fn an_insert_is_capped_once_and_keeps_its_own_block() {
    let (mut db, sizes) = open();
    run(
        &mut db,
        &[
            "CREATE TABLE m (i UInt32) ENGINE = MemoryStore SETTINGS max_rows = 150",
            &numbers("m", 0, 100),
        ],
    );
    // The new block is past the cap by itself: it stays, the older block goes.
    run(&mut db, &[&numbers("m", 100, 200)]);
    assert_eq!(sizes.last("m").0, 200);
    assert_eq!(rows(&mut db, "SELECT min(i), max(i) FROM m"), ["100|299"]);
    // A mutation rewrites the block in place and inserts nothing: it drops nothing, though the
    // table stays past the cap.
    run(
        &mut db,
        &["ALTER TABLE m UPDATE i = i + 1000 WHERE i >= 290"],
    );
    assert_eq!(sizes.last("m").0, 200);
    assert_eq!(rows(&mut db, "SELECT count(), max(i) FROM m"), ["200|1299"]);
    // The next INSERT does: the oldest block goes, whole, with the rows the mutation changed.
    run(&mut db, &[&numbers("m", 5000, 1)]);
    assert_eq!(rows(&mut db, "SELECT count(), min(i) FROM m"), ["1|5000"]);
}
