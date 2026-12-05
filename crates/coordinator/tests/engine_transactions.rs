/*! A test engine records append, publication and abort hooks through the public SQL engine. */

use std::rc::Rc;
use std::sync::{Arc, Mutex};

use coordinator::{Error, ErrorCode};
use coordinator_catalog::{Capabilities, Capability, IndexDef, TableDef};
use coordinator_engine::{Engine, EngineRegistry, builtin_registry};
use coordinator_storage::{
    EngineState, ReadCtx, ScanCursor, ScanRequest, StorageEngine, StorageTable, WriteCtx,
};
use coordinator_types::{Row, Value};

#[derive(Default)]
struct Events {
    log: Mutex<Vec<String>>,
    fail: Mutex<Option<&'static str>>,
}

impl Events {
    fn record(&self, event: String) -> coordinator::Result<()> {
        let hook = event.split(' ').next().unwrap_or_default().to_string();
        self.log.lock().unwrap().push(event);
        if self.fail.lock().unwrap().as_deref() == Some(hook.as_str()) {
            return Err(Error::new(ErrorCode::IoError, format!("{hook} failed")));
        }
        Ok(())
    }

    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.log.lock().unwrap())
    }

    fn fail(&self, hook: Option<&'static str>) {
        *self.fail.lock().unwrap() = hook;
    }
}

struct EventsEngine(Arc<Events>);

struct EventsTable {
    def: TableDef,
    events: Arc<Events>,
}

struct NoRows;

impl ScanCursor for NoRows {
    fn next_row(&mut self) -> coordinator::Result<Option<Row>> {
        Ok(None)
    }
}

impl StorageEngine for EventsEngine {
    fn name(&self) -> &'static str {
        "Events"
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities::from(Capability::Persistence)
    }

    fn open_table(
        &self,
        _: &EngineState,
        table: &TableDef,
        _: &[&IndexDef],
    ) -> coordinator::Result<Rc<dyn StorageTable>> {
        Ok(Rc::new(EventsTable {
            def: table.clone(),
            events: Arc::clone(&self.0),
        }))
    }
}

impl StorageTable for EventsTable {
    fn def(&self) -> &TableDef {
        &self.def
    }

    fn scan<'a>(
        &'a self,
        _: ReadCtx<'a>,
        _: &ScanRequest,
    ) -> coordinator::Result<Box<dyn ScanCursor + 'a>> {
        Ok(Box::new(NoRows))
    }

    fn append(&self, _: ReadCtx<'_>, row: Row) -> coordinator::Result<()> {
        self.events
            .record(format!("append {}", row[0].as_i64().unwrap_or_default()))
    }

    fn finish_statement(&self, _: &mut WriteCtx<'_>) -> coordinator::Result<()> {
        self.events.record("finish".into())
    }

    fn rolled_back(&self, _: ReadCtx<'_>) {
        let _ = self.events.record("rolled_back".into());
    }
}

fn registry(events: &Arc<Events>) -> Arc<EngineRegistry> {
    let mut registry = builtin_registry();
    registry
        .register(Arc::new(EventsEngine(Arc::clone(events))))
        .unwrap();
    Arc::new(registry)
}

fn events_db() -> (Box<dyn Engine>, Arc<Events>) {
    let events = Arc::new(Events::default());
    let mut db = coordinator_engine::open_in_memory_with(registry(&events)).unwrap();
    db.execute("CREATE TABLE j(a Int64, CONSTRAINT check_0 CHECK (a > 0)) ENGINE = Events; CREATE TABLE bt(a Int64)").unwrap();
    events.take();
    (db, events)
}

fn run(db: &mut Box<dyn Engine>, sql: &[&str]) {
    for stmt in sql {
        db.execute(stmt).unwrap_or_else(|e| panic!("{stmt}: {e}"));
    }
}

#[test]
fn a_write_finishes_on_its_own() {
    let (mut db, events) = events_db();
    run(&mut db, &["INSERT INTO j VALUES (1), (2)"]);
    assert_eq!(events.take(), ["append 1", "append 2", "finish"]);
    run(&mut db, &["INSERT INTO j VALUES (3)"]);
    assert_eq!(
        events.take(),
        ["append 3", "finish"],
        "each statement starts anew"
    );
}

#[test]
fn a_statement_that_does_not_write_the_table_calls_no_hook() {
    let (mut db, events) = events_db();
    run(
        &mut db,
        &["INSERT INTO bt VALUES (2)", "SELECT count(*) FROM j"],
    );
    assert!(events.take().is_empty());
}

#[test]
fn a_failed_statement_leaves_nothing() {
    let (mut db, events) = events_db();
    run(
        &mut db,
        &[
            "CREATE TABLE b2(a Int64, CONSTRAINT check_0 CHECK (a > 0))",
            "INSERT INTO b2 VALUES (7)",
        ],
    );
    let err = db.execute("INSERT INTO j VALUES (1), (0)").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::CheckViolation);
    assert_eq!(events.take(), ["append 1", "rolled_back"]);
    let err = db.execute("INSERT INTO b2 VALUES (8), (0)").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::CheckViolation);
    let rows = db.query("SELECT a FROM b2").unwrap().rows;
    assert_eq!(
        rows,
        [vec![Value::Int64(7)]],
        "the failed statement's rows are gone, the earlier one's kept"
    );
}

#[test]
fn a_failed_finish_undoes_the_statement() {
    let (mut db, events) = events_db();
    events.fail(Some("finish"));
    let err = db.execute("INSERT INTO j VALUES (1)").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::IoError);
    assert_eq!(err.message(), "finish failed");
    assert_eq!(events.take(), ["append 1", "finish", "rolled_back"]);
}

#[test]
fn a_create_that_fails_ends_the_new_table() {
    let (mut db, events) = events_db();
    events.fail(Some("append"));
    let err = db
        .execute("CREATE TABLE v ENGINE = Events AS SELECT CAST(5 AS Int64) AS a")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::IoError);
    assert_eq!(
        events.take(),
        ["append 5", "rolled_back"],
        "the table is gone with the statement"
    );
    events.fail(None);

    run(
        &mut db,
        &[
            "CREATE TABLE v(a Int64) ENGINE = Events",
            "INSERT INTO v VALUES (6)",
        ],
    );
    assert_eq!(events.take(), ["append 6", "finish"]);
}
