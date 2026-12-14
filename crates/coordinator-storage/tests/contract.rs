/*!
 * The storage interface without a real engine: the registry, a session's table cache,
 * the namespace resolution of the views and sets, the refusals a table's unimplemented
 * calls default to, how a statement points at a row, and what a participating table and
 * its engine hear of a statement. A stub engine that keeps no rows stands in for the
 * engines.
 */

use std::sync::atomic::{AtomicU8, AtomicU16, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use coordinator_catalog::{
    Capabilities, Capability, CatalogSnapshot, IndexDef, StorageBinding, TableDef,
};
use coordinator_files::MemFiles;
use coordinator_sql::{Statement, parse};
use coordinator_storage::{
    EngineRegistry, EngineState, ReadCtx, ScanCursor, ScanRequest, StorageEngine, StorageSession,
    StorageTable, WriteCtx,
};
use coordinator_types::{DatabaseId, ErrorCode, Result, Row};

/** An engine whose tables hold no rows and support nothing but appending. */
struct Stub(&'static str);

/** How many tables the stub engine has opened, per connection. */
#[derive(Default)]
struct Opened(AtomicUsize);

impl StorageEngine for Stub {
    fn name(&self) -> &'static str {
        self.0
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities::EMPTY.with(Capability::Persistence)
    }

    fn open_table(
        &self,
        state: &EngineState,
        table: &TableDef,
        _indexes: &[&IndexDef],
    ) -> Result<Box<dyn StorageTable>> {
        let opened = state.get::<Opened>();
        opened.0.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(StubTable(table.clone())))
    }
}

struct StubTable(TableDef);

struct NoRows;

impl ScanCursor for NoRows {
    fn next_row(&mut self) -> Result<Option<Row>> {
        Ok(None)
    }
}

impl StorageTable for StubTable {
    fn def(&self) -> &TableDef {
        &self.0
    }

    fn scan<'a>(
        &'a self,
        _ctx: ReadCtx<'a>,
        _req: &ScanRequest,
    ) -> Result<Box<dyn ScanCursor + 'a>> {
        Ok(Box::new(NoRows))
    }

    fn append(&self, _ctx: ReadCtx<'_>, _row: Row) -> Result<()> {
        Ok(())
    }
}

/** A table `t(a Int64)` of the stub engine named `engine`. */
fn stub_table(engine: &str) -> TableDef {
    let sql = "CREATE TABLE t(a Int64)";
    let Statement::CreateTable(stmt) = &parse(sql).unwrap().statements[0] else {
        unreachable!()
    };
    let mut def = coordinator_catalog::table_def_from_ast(stmt, None).unwrap();
    def.storage = StorageBinding {
        engine: engine.to_string(),
        capabilities: Capabilities::EMPTY.with(Capability::Persistence),
        ..StorageBinding::default()
    };
    def
}

fn registry() -> Arc<EngineRegistry> {
    let mut registry = EngineRegistry::new();
    registry.register(Arc::new(Stub("Log"))).unwrap();
    Arc::new(registry)
}

#[test]
fn the_registry_finds_engines_by_their_exact_name() {
    let mut registry = EngineRegistry::new();
    registry.register(Arc::new(Stub("Log"))).unwrap();
    assert_eq!(registry.engine("Log").unwrap().name(), "Log");
    assert_eq!(registry.default_engine().name(), "Log");
    let err = registry.engine("log").err().unwrap();
    assert_eq!(err.error_code(), ErrorCode::UnknownStorage);
    assert_eq!(err.message(), "unknown table engine: log");
    registry.set_default("Log").unwrap();
    assert_eq!(registry.default_engine().name(), "Log");
    assert_eq!(
        registry.set_default("Nope").unwrap_err().error_code(),
        ErrorCode::UnknownStorage
    );
    let err = registry.register(Arc::new(Stub("Log"))).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::InternalError);
    assert_eq!(err.message(), "table engine Log is registered twice");
    assert_eq!(
        registry.engines().map(|e| e.name()).collect::<Vec<_>>(),
        ["Log"]
    );
}

#[test]
fn a_binding_names_its_registered_engine() {
    let registry = registry();
    let binding = EngineRegistry::binding(&Stub("Log"));
    assert_eq!(binding.engine, "Log");
    assert_eq!(registry.engine_of(&binding).unwrap().name(), "Log");
    assert_eq!(
        registry
            .engine_of(&StorageBinding::default())
            .err()
            .unwrap()
            .error_code(),
        ErrorCode::UnknownStorage
    );
    let missing = StorageBinding {
        engine: "Gone".into(),
        ..StorageBinding::default()
    };
    assert_eq!(
        registry.engine_of(&missing).err().unwrap().error_code(),
        ErrorCode::UnknownStorage
    );
}

#[test]
fn engine_state_keeps_one_value_per_type() {
    let state = EngineState::new(Arc::new(MemFiles::new()));
    state.get::<AtomicU8>().store(3, Ordering::Relaxed);
    state.get::<AtomicU16>().store(9, Ordering::Relaxed);
    assert_eq!(state.get::<AtomicU8>().load(Ordering::Relaxed), 3);
    assert_eq!(state.get::<AtomicU16>().load(Ordering::Relaxed), 9);
}

#[test]
fn a_session_opens_each_table_once_per_statement() {
    let mut session = StorageSession::new(registry(), Arc::new(MemFiles::new()));
    let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, Vec::new());
    let def = stub_table("Log");
    let first: *const dyn StorageTable =
        session.table(&catalog, DatabaseId::DEFAULT, &def).unwrap();
    let second: *const dyn StorageTable =
        session.table(&catalog, DatabaseId::DEFAULT, &def).unwrap();
    assert!(std::ptr::addr_eq(first, second));
    assert_eq!(session.state().get::<Opened>().0.load(Ordering::Relaxed), 1);
    session.end_statement();
    session.table(&catalog, DatabaseId::DEFAULT, &def).unwrap();
    assert_eq!(
        session.state().get::<Opened>().0.load(Ordering::Relaxed),
        2,
        "a new statement opens the table anew"
    );
    let cached: *const dyn StorageTable =
        session.table(&catalog, DatabaseId::DEFAULT, &def).unwrap();
    let reopened = session.reopen(&catalog, DatabaseId::DEFAULT, &def).unwrap();
    assert!(
        !std::ptr::addr_eq(cached, &*reopened as *const dyn StorageTable),
        "a reopen bypasses the statement's tables"
    );
    assert_eq!(session.state().get::<Opened>().0.load(Ordering::Relaxed), 3);
    let again: *const dyn StorageTable =
        session.table(&catalog, DatabaseId::DEFAULT, &def).unwrap();
    assert!(
        std::ptr::addr_eq(cached, again),
        "and does not replace them"
    );
    let gone = stub_table("Gone");
    let err = StorageSession::new(registry(), Arc::new(MemFiles::new()))
        .table(&catalog, DatabaseId::DEFAULT, &gone)
        .err()
        .unwrap();
    assert_eq!(err.error_code(), ErrorCode::UnknownStorage);
    let err = session
        .reopen(&catalog, DatabaseId::DEFAULT, &gone)
        .err()
        .unwrap();
    assert_eq!(err.error_code(), ErrorCode::UnknownStorage);
}

/** A table that takes part in statements and records the hooks it hears in `log`. */
struct Participant {
    def: TableDef,
    log: Arc<Mutex<Vec<String>>>,
    /** A hook name this table fails with `IO_ERROR`. */
    fails: Option<&'static str>,
}

impl Participant {
    fn hear(&self, event: String) -> Result<()> {
        let hook = event.split(' ').next().unwrap_or_default().to_string();
        self.log
            .lock()
            .unwrap()
            .push(format!("{} {event}", self.def.name));
        if self.fails == Some(hook.as_str()) {
            return Err(coordinator_types::Error::new(
                ErrorCode::IoError,
                format!("{hook} failed"),
            ));
        }
        Ok(())
    }
}

impl StorageTable for Participant {
    fn def(&self) -> &TableDef {
        &self.def
    }

    fn scan<'a>(
        &'a self,
        _ctx: ReadCtx<'a>,
        _req: &ScanRequest,
    ) -> Result<Box<dyn ScanCursor + 'a>> {
        Ok(Box::new(NoRows))
    }

    fn append(&self, _ctx: ReadCtx<'_>, _row: Row) -> Result<()> {
        Ok(())
    }

    fn finish_statement(&self, _ctx: &mut WriteCtx<'_>) -> Result<()> {
        self.hear("finish".into())
    }

    fn rolled_back(&self, _ctx: ReadCtx<'_>) {
        let _ = self.hear("rolled_back".into());
    }
}

/**
 * A table joins a statement once, by its id, whatever its handle's name. `finish_statement`
 * tells the tables in the order they joined, empties the statement, and queues each for
 * maintenance; a table that fails it stops the calls and stays with those not told, for
 * `abort_statement`, which queues them too.
 */
#[test]
fn a_table_joins_once_and_hears_the_statement() {
    let session = StorageSession::new(registry(), Arc::new(MemFiles::new()));
    let log = Arc::new(Mutex::new(Vec::new()));
    let take_log = || std::mem::take(&mut *log.lock().unwrap());
    let table = |name: &str, id: u128, fails| -> Box<dyn StorageTable> {
        let mut def = stub_table("Log");
        def.name = name.to_string();
        def.storage.table_id = id;
        Box::new(Participant {
            def,
            log: Arc::clone(&log),
            fails,
        })
    };
    assert!(!session.has_participants());

    session.join(table("a", 7, None));
    session.join(table("a", 7, None));
    session.join(table("renamed", 7, None));
    session.join(table("b", 8, None));
    assert!(session.has_participants());
    session.finish_statement().unwrap();
    assert_eq!(
        take_log(),
        ["a finish", "b finish"],
        "one join per table id"
    );
    assert!(
        !session.has_participants(),
        "a finished statement ends the participation"
    );
    let mut queued = session.take_maintenance();
    queued.sort_unstable();
    assert_eq!(queued, [7, 8]);
    session.finish_statement().unwrap();
    assert!(take_log().is_empty());
    assert!(session.take_maintenance().is_empty());

    session.join(table("c", 9, Some("finish")));
    session.join(table("d", 10, None));
    let err = session.finish_statement().unwrap_err();
    assert_eq!(
        (err.error_code(), err.message()),
        (ErrorCode::IoError, "finish failed")
    );
    assert_eq!(
        take_log(),
        ["c finish", "c rolled_back", "d rolled_back"],
        "a failed finish rolls back the failing and remaining participants"
    );
    assert!(
        !session.has_participants(),
        "rollback ends participation for the failed statement"
    );
    let mut queued = session.take_maintenance();
    queued.sort_unstable();
    assert_eq!(queued, [9, 10]);
    session.abort_statement();
    assert!(take_log().is_empty());
    assert!(!session.has_participants());
    assert!(
        session.take_maintenance().is_empty(),
        "already drained maintenance for the rolled-back statement"
    );
}

// ---- Sorting keys ------------------------------------------------------------------------

/** An engine whose tables have a sorting key, and otherwise hold no rows. */
struct Sorted;

impl StorageEngine for Sorted {
    fn name(&self) -> &'static str {
        "Sorted"
    }

    fn capabilities(&self) -> Capabilities {
        Capability::Persistence | Capability::SortingKey
    }

    fn open_table(
        &self,
        _state: &EngineState,
        table: &TableDef,
        _indexes: &[&IndexDef],
    ) -> Result<Box<dyn StorageTable>> {
        Ok(Box::new(StubTable(table.clone())))
    }
}

/**
 * The table `t(a Int64, b String, n Nullable(Int64), v Int64 AS (a + 1), d Dynamic)`, as
 * the catalog builds it: `v` is a VIRTUAL generated column, `n` and `d` have types no key
 * can hold.
 */
fn key_table() -> TableDef {
    let sql =
        "CREATE TABLE t(a Int64, b String, n Nullable(Int64), v Int64 ALIAS (a + 1), d Dynamic)";
    let Statement::CreateTable(stmt) = &parse(sql).unwrap().statements[0] else {
        unreachable!()
    };
    coordinator_catalog::table_def_from_ast(stmt, None).unwrap()
}

/** The storage clause `text` (`ENGINE = Sorted ORDER BY a`, ...) as the parser reads it. */
fn clause(text: &str) -> coordinator_sql::StorageClause {
    let sql = format!("CREATE TABLE x(a Int64) {text}");
    let Statement::CreateTable(stmt) = &parse(&sql).unwrap().statements[0] else {
        unreachable!()
    };
    stmt.storage.clone().unwrap()
}

/** The key `text` gives [`key_table`] at `CREATE TABLE`, as (columns, primary length). */
fn bind_key(text: &str) -> Result<(Vec<usize>, usize)> {
    use coordinator_catalog::{BindPurpose, StorageBinder};
    let mut registry = EngineRegistry::new();
    registry.register(Arc::new(Sorted)).unwrap();
    let clause = clause(&format!("ENGINE = Sorted {text}"));
    let needs = Capabilities::from(Capability::SortingKey);
    let binding = registry.bind(&key_table(), Some(&clause), BindPurpose::Create { needs })?;
    let key = binding
        .sorting_key
        .expect("an engine with a sorting key has a resolved key");
    Ok((key.columns, key.primary_len))
}

#[test]
fn a_sorting_key_resolves_to_column_positions() {
    let cases: [(&str, &[usize], usize); 9] = [
        ("", &[], 0),
        ("ORDER BY tuple()", &[], 0),
        ("ORDER BY ()", &[], 0),
        ("ORDER BY a", &[0], 1),
        ("ORDER BY (b, A)", &[1, 0], 2),
        ("ORDER BY tuple(b, a)", &[1, 0], 2),
        ("ORDER BY (b, a) PRIMARY KEY b", &[1, 0], 1),
        ("PRIMARY KEY (b, a)", &[1, 0], 2),
        ("PRIMARY KEY tuple() ORDER BY (a, b)", &[0, 1], 0),
    ];
    for (text, columns, primary_len) in cases {
        assert_eq!(
            bind_key(text).unwrap(),
            (columns.to_vec(), primary_len),
            "{text}"
        );
    }
}

#[test]
fn a_sorting_key_that_does_not_resolve_is_refused_with_its_cause() {
    let cases = [
        (
            "ORDER BY a + 1",
            ErrorCode::SortingKeyElementNotAStoredColumn,
        ),
        (
            "ORDER BY (a, 1)",
            ErrorCode::SortingKeyElementNotAStoredColumn,
        ),
        (
            "PRIMARY KEY lower(b)",
            ErrorCode::SortingKeyElementNotAStoredColumn,
        ),
        ("ORDER BY v", ErrorCode::SortingKeyElementNotAStoredColumn),
        ("ORDER BY t.a", ErrorCode::SortingKeyElementNotAStoredColumn),
        ("ORDER BY x", ErrorCode::UnknownColumn),
        ("ORDER BY a PRIMARY KEY x", ErrorCode::UnknownColumn),
        ("ORDER BY (a, b, a)", ErrorCode::DuplicateSortingKeyColumn),
        (
            "ORDER BY a PRIMARY KEY (A, a)",
            ErrorCode::DuplicateSortingKeyColumn,
        ),
        (
            "ORDER BY (a, b) PRIMARY KEY b",
            ErrorCode::PrimaryKeyNotPrefixOfSortingKey,
        ),
        (
            "ORDER BY a PRIMARY KEY (a, b)",
            ErrorCode::PrimaryKeyNotPrefixOfSortingKey,
        ),
        ("ORDER BY n", ErrorCode::IllegalTypeOfArgument),
        ("ORDER BY (a, d)", ErrorCode::IllegalTypeOfArgument),
    ];
    for (text, code) in cases {
        let err = bind_key(text).unwrap_err();
        assert_eq!(err.error_code(), code, "{text}: {}", err.message());
    }
    assert_eq!(
        bind_key("ORDER BY (a, b) PRIMARY KEY b")
            .unwrap_err()
            .message(),
        "PRIMARY KEY (b) of table t is not a prefix of its ORDER BY (a, b)"
    );
    assert_eq!(
        bind_key("ORDER BY (a, b, A)").unwrap_err().message(),
        "column a appears twice in ORDER BY of table t"
    );
    assert_eq!(
        bind_key("ORDER BY x").unwrap_err().message(),
        "table t has no column named x"
    );
}

#[test]
fn a_loaded_key_that_does_not_resolve_fails_only_the_opening_of_its_table() {
    use coordinator_catalog::{BindPurpose, StorageBinder};
    let mut registry = EngineRegistry::new();
    registry.register(Arc::new(Sorted)).unwrap();
    registry.register(Arc::new(Stub("Log"))).unwrap();
    let registry = Arc::new(registry);
    let table = key_table();
    let bad = clause("ENGINE = Sorted ORDER BY n");
    let mut def = table.clone();
    def.storage = registry
        .bind(&table, Some(&bad), BindPurpose::Load { engine: "Sorted" })
        .unwrap();
    assert_eq!(def.storage.sorting_key, None);
    let reason = def.storage.key_error.clone().expect("the reason is kept");
    let session = StorageSession::new(Arc::clone(&registry), Arc::new(MemFiles::new()));
    let catalog = CatalogSnapshot::single(DatabaseId::DEFAULT, Vec::new());
    let err = session
        .table(&catalog, DatabaseId::DEFAULT, &def)
        .err()
        .unwrap();
    assert_eq!(err.error_code(), ErrorCode::FormatError);
    assert_eq!(err.message(), reason);
    assert_eq!(
        session
            .reopen(&catalog, DatabaseId::DEFAULT, &def)
            .err()
            .unwrap()
            .error_code(),
        ErrorCode::FormatError
    );

    // An engine without the capability has no key, whatever the clause.
    let log = registry
        .bind(&table, Some(&bad), BindPurpose::Load { engine: "Log" })
        .unwrap();
    assert_eq!((log.sorting_key, log.key_error), (None, None));
    let good = clause("ENGINE = Sorted ORDER BY b");
    let sorted = registry
        .bind(&table, Some(&good), BindPurpose::Load { engine: "Sorted" })
        .unwrap();
    assert_eq!(sorted.sorting_key.map(|k| k.columns), Some(vec![1]));
}
