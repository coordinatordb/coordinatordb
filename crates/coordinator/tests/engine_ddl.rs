/*! Custom table files follow create, delayed drop, restart recovery and column-definition hooks. */

mod test_paths;

use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use coordinator::ErrorCode;
use coordinator_catalog::{Capabilities, Capability, IndexDef, TableDef};
use coordinator_engine::{Engine, EngineRegistry, builtin_registry};
use coordinator_storage::{
    EngineState, ReadCtx, ScanCursor, ScanRequest, StorageEngine, StorageTable, WriteCtx,
};
use coordinator_types::{Error, Result, Row, Value};

#[derive(Default)]
struct Log {
    events: Mutex<Vec<String>>,

    refuse_drop: AtomicBool,

    parked_scan: Mutex<Option<Arc<Barrier>>>,
}

impl Log {
    fn record(&self, event: String) {
        self.events.lock().unwrap().push(event);
    }

    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.events.lock().unwrap())
    }

    fn park(&self) -> Arc<Barrier> {
        let barrier = Arc::new(Barrier::new(2));
        *self.parked_scan.lock().unwrap() = Some(Arc::clone(&barrier));
        barrier
    }
}

struct FilesEngine(Arc<Log>);

struct FilesTable {
    def: TableDef,
    log: Arc<Log>,
}

fn data_path(id: u128) -> String {
    format!("{}/data", coordinator_types::table_data_path(id))
}

fn len_path(id: u128) -> String {
    format!("{}/len", coordinator_types::table_data_path(id))
}

fn recorded_len(ctx: ReadCtx<'_>, id: u128) -> Result<u64> {
    let mut bytes = [0; 8];
    ctx.files()
        .open(&len_path(id))?
        .read_exact_at(&mut bytes, 0)?;
    Ok(u64::from_le_bytes(bytes))
}

fn cut_to_recorded(ctx: ReadCtx<'_>, id: u128) -> Result<()> {
    let len = recorded_len(ctx, id)?;
    let file = ctx.files().open(&data_path(id))?;
    if file.len()? > len {
        file.set_len(len)?;
    }
    Ok(())
}

impl StorageEngine for FilesEngine {
    fn name(&self) -> &'static str {
        "Files"
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities::from(Capability::Persistence) | Capability::AlterColumns
    }

    fn create_table(&self, ctx: &mut WriteCtx<'_>, table: &TableDef) -> Result<()> {
        let id = table.storage.table_id;
        let found = ctx.files().list(&coordinator_types::table_data_path(id))?;
        self.0.record(format!("create {} {:?}", table.name, found));
        ctx.files().create(&data_path(id))?;
        ctx.files()
            .create(&len_path(id))?
            .write_all_at(&0u64.to_le_bytes(), 0)
    }

    fn drop_table(&self, _: &mut WriteCtx<'_>, table: &TableDef) -> Result<()> {
        self.0.record(format!("drop {}", table.name));
        if self.0.refuse_drop.load(Ordering::Relaxed) {
            return Err(Error::io(format!("cannot drop {}", table.name)));
        }
        Ok(())
    }

    fn recover(&self, ctx: ReadCtx<'_>, tables: &[&TableDef]) -> Result<()> {
        let names: Vec<&str> = tables.iter().map(|t| t.name.as_str()).collect();
        self.0.record(format!("recover {names:?}"));
        for table in tables {
            cut_to_recorded(ctx, table.storage.table_id)?;
        }
        Ok(())
    }

    fn open_table(
        &self,
        _: &EngineState,
        table: &TableDef,
        _: &[&IndexDef],
    ) -> Result<Rc<dyn StorageTable>> {
        Ok(Rc::new(FilesTable {
            def: table.clone(),
            log: Arc::clone(&self.0),
        }))
    }
}

struct FileRows {
    bytes: Vec<u8>,
    at: usize,
    width: usize,
}

impl ScanCursor for FileRows {
    fn next_row(&mut self) -> Result<Option<Row>> {
        let Some(chunk) = self.bytes.get(self.at..self.at + 8) else {
            return Ok(None);
        };
        self.at += 8;
        let mut row = vec![Value::Int64(i64::from_le_bytes(chunk.try_into().unwrap()))];
        row.resize(self.width, Value::Null);
        Ok(Some(row))
    }
}

impl StorageTable for FilesTable {
    fn def(&self) -> &TableDef {
        &self.def
    }

    fn scan<'a>(&'a self, ctx: ReadCtx<'a>, _: &ScanRequest) -> Result<Box<dyn ScanCursor + 'a>> {
        if let Some(barrier) = self.log.parked_scan.lock().unwrap().take() {
            barrier.wait();
            barrier.wait();
        }
        let id = self.def.storage.table_id;
        let mut bytes = vec![0; recorded_len(ctx, id)? as usize];
        ctx.files()
            .open(&data_path(id))?
            .read_exact_at(&mut bytes, 0)?;
        Ok(Box::new(FileRows {
            bytes,
            at: 0,
            width: self.def.columns.len(),
        }))
    }

    fn append(&self, ctx: ReadCtx<'_>, row: Row) -> Result<()> {
        let file = ctx.files().open(&data_path(self.def.storage.table_id))?;
        let value = row[0].as_i64().unwrap_or_default();
        file.write_all_at(&value.to_le_bytes(), file.len()?)
    }

    fn add_mutation(
        &self,
        _: ReadCtx<'_>,
        _: coordinator_storage::NewMutation,
        after: Option<&TableDef>,
    ) -> Result<u64> {
        let after = after.expect("column mutation target");
        let names = |t: &TableDef| t.columns.iter().map(|c| c.name.clone()).collect::<Vec<_>>();
        self.log.record(format!(
            "column_mutation {:?} -> {:?}",
            names(&self.def),
            names(after)
        ));
        Ok(1)
    }

    fn finish_statement(&self, ctx: &mut WriteCtx<'_>) -> Result<()> {
        let id = self.def.storage.table_id;
        let len = ctx.files().open(&data_path(id))?.len()?;
        ctx.files()
            .open(&len_path(id))?
            .write_all_at(&len.to_le_bytes(), 0)
    }

    fn rolled_back(&self, ctx: ReadCtx<'_>) {
        let _ = cut_to_recorded(ctx, self.def.storage.table_id);
    }

    fn schema_changed(&self, table: &TableDef, _: &[&IndexDef]) -> Result<()> {
        self.log.record(format!(
            "schema_changed {} {}",
            table.name,
            table.columns.len()
        ));
        Ok(())
    }
}

struct VoidEngine;

struct VoidTable(TableDef);

struct NoRows;

impl ScanCursor for NoRows {
    fn next_row(&mut self) -> Result<Option<Row>> {
        Ok(None)
    }
}

impl StorageEngine for VoidEngine {
    fn name(&self) -> &'static str {
        "Void"
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities::EMPTY
    }

    fn open_table(
        &self,
        _: &EngineState,
        table: &TableDef,
        _: &[&IndexDef],
    ) -> Result<Rc<dyn StorageTable>> {
        Ok(Rc::new(VoidTable(table.clone())))
    }
}

impl StorageTable for VoidTable {
    fn def(&self) -> &TableDef {
        &self.0
    }

    fn scan<'a>(&'a self, _: ReadCtx<'a>, _: &ScanRequest) -> Result<Box<dyn ScanCursor + 'a>> {
        Ok(Box::new(NoRows))
    }

    fn append(&self, _: ReadCtx<'_>, _: Row) -> Result<()> {
        Ok(())
    }
}

struct RefusingEngine;

impl StorageEngine for RefusingEngine {
    fn name(&self) -> &'static str {
        "Refusing"
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities::EMPTY
    }

    fn create_table(&self, _: &mut WriteCtx<'_>, table: &TableDef) -> Result<()> {
        Err(Error::io(format!("cannot create {}", table.name)))
    }

    fn open_table(
        &self,
        _: &EngineState,
        table: &TableDef,
        _: &[&IndexDef],
    ) -> Result<Rc<dyn StorageTable>> {
        Ok(Rc::new(VoidTable(table.clone())))
    }
}

fn registry(log: &Arc<Log>) -> Arc<EngineRegistry> {
    let mut registry = builtin_registry();
    registry
        .register(Arc::new(FilesEngine(Arc::clone(log))))
        .unwrap();
    registry.register(Arc::new(VoidEngine)).unwrap();
    registry.register(Arc::new(RefusingEngine)).unwrap();
    Arc::new(registry)
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> TempDir {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "coordinator_engine_ddl_{}_{n}_{nanos}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        TempDir(path)
    }

    fn table_dir(&self, id: u128) -> test_paths::StorePath {
        test_paths::StorePath::new(&self.0, coordinator_types::table_data_path(id))
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open(dir: &Path, log: &Arc<Log>) -> Box<dyn Engine> {
    coordinator_engine::open_with(dir, registry(log)).unwrap()
}

fn run(db: &mut Box<dyn Engine>, sql: &[&str]) {
    for stmt in sql {
        db.execute(stmt).unwrap_or_else(|e| panic!("{stmt}: {e}"));
    }
}

fn rows(db: &mut Box<dyn Engine>, sql: &str) -> Vec<Row> {
    db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}")).rows
}

fn table_id(db: &mut Box<dyn Engine>, name: &str) -> u128 {
    let result = rows(
        db,
        &format!(
            "SELECT to_string(uuid) FROM system.table_catalog WHERE database_name = 'default' AND object_name = '{name}'"
        ),
    );
    assert_eq!(result.len(), 1, "one table UUID");
    coordinator_types::parse_uuid(
        std::str::from_utf8(result[0][0].as_bytes().expect("UUID text")).expect("UUID UTF-8"),
    )
    .expect("valid UUID")
}

#[test]
fn create_makes_an_empty_directory_and_drop_removes_it() {
    let dir = TempDir::new();
    let log = Arc::new(Log::default());
    let mut db = open(&dir.0, &log);
    run(&mut db, &["CREATE TABLE f(a Int64) ENGINE = Files"]);
    let id = table_id(&mut db, "f");
    assert!(
        log.take().iter().any(|event| event == "create f []"),
        "the engine sees an empty table directory"
    );
    assert!(dir.table_dir(id).join("data").is_file());
    assert_eq!(
        dir.table_dir(id).join("len").read().unwrap(),
        0u64.to_le_bytes()
    );

    run(&mut db, &["DROP TABLE f SYNC"]);
    assert_eq!(log.take(), ["drop f"]);
    assert!(!dir.table_dir(id).exists());
}

#[test]
fn a_dropped_table_keeps_its_files_until_the_statements_that_began_before_end() {
    let dir = TempDir::new();
    let log = Arc::new(Log::default());

    let mut writer = open(&dir.0, &log);
    run(
        &mut writer,
        &[
            "CREATE TABLE f(a Int64) ENGINE = Files",
            "INSERT INTO f VALUES (1), (2)",
        ],
    );
    let id = table_id(&mut writer, "f");

    let parked = log.park();
    let reader = std::thread::spawn({
        let (path, log) = (dir.0.clone(), Arc::clone(&log));
        move || rows(&mut open(&path, &log), "SELECT a FROM f")
    });
    parked.wait();
    run(&mut writer, &["DROP TABLE f"]);
    assert!(
        dir.table_dir(id).exists(),
        "a statement that began before the drop may still read the files"
    );
    parked.wait();
    assert_eq!(
        reader.join().unwrap(),
        [vec![Value::Int64(1)], vec![Value::Int64(2)]]
    );
    assert!(
        dir.table_dir(id).exists(),
        "the delay retains files after the final reader ends"
    );

    run(&mut writer, &["CREATE TABLE g(a Int64) ENGINE = Files"]);
    let id = table_id(&mut writer, "g");
    run(&mut writer, &["DROP TABLE g SYNC"]);
    assert!(!dir.table_dir(id).exists());
}

#[test]
fn a_failed_drop_keeps_the_table_and_its_rows() {
    let dir = TempDir::new();
    let log = Arc::new(Log::default());
    let mut db = open(&dir.0, &log);
    run(
        &mut db,
        &[
            "CREATE TABLE f(a Int64) ENGINE = Files",
            "INSERT INTO f VALUES (1), (2)",
        ],
    );
    let id = table_id(&mut db, "f");
    log.refuse_drop.store(true, Ordering::Relaxed);
    let err = db.execute("DROP TABLE f").unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::IoError);
    log.refuse_drop.store(false, Ordering::Relaxed);
    assert!(dir.table_dir(id).exists());
    assert_eq!(
        rows(&mut db, "SELECT a FROM f"),
        [vec![Value::Int64(1)], vec![Value::Int64(2)]]
    );
}

#[test]
fn a_failed_create_removes_its_directory_and_keeps_later_uuids_independent() {
    let dir = TempDir::new();
    let log = Arc::new(Log::default());
    let mut db = open(&dir.0, &log);
    run(
        &mut db,
        &[
            "CREATE TABLE f(a Int64) ENGINE = Files",
            "INSERT INTO f VALUES (1)",
        ],
    );
    let id = table_id(&mut db, "f");

    let err = db
        .execute("CREATE TABLE r(a Int64) ENGINE = Refusing")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::IoError);

    let err = db
        .execute("CREATE TABLE c ENGINE = Files AS SELECT a % 0 AS a FROM f")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::IllegalDivision);

    let tables = "SELECT object_name FROM system.table_catalog WHERE database_name = 'default' AND object_name IN ('f', 'r', 'c')";
    assert_eq!(rows(&mut db, tables), [vec![Value::string("f")]]);
    assert_eq!(test_paths::table_directories(&dir.0), [dir.table_dir(id)]);
    run(&mut db, &["CREATE TABLE h(a Int64) ENGINE = Files"]);
    let later = table_id(&mut db, "h");
    assert_ne!(later, id);
    assert!(dir.table_dir(later).exists());
    drop(db);
    let mut db = open(&dir.0, &log);
    assert_eq!(rows(&mut db, tables), [vec![Value::string("f")]]);
    assert_eq!(rows(&mut db, "SELECT a FROM f"), [vec![Value::Int64(1)]]);
}

#[test]
fn rows_persist_across_a_reopen() {
    let dir = TempDir::new();
    let log = Arc::new(Log::default());
    {
        let mut db = open(&dir.0, &log);
        run(
            &mut db,
            &[
                "CREATE TABLE f(a Int64) ENGINE = Files",
                "INSERT INTO f VALUES (1), (2)",
            ],
        );
        assert_eq!(
            rows(&mut db, "SELECT a FROM f"),
            [vec![Value::Int64(1)], vec![Value::Int64(2)]]
        );
    }
    let mut db = open(&dir.0, &log);
    assert_eq!(
        rows(&mut db, "SELECT a FROM f"),
        [vec![Value::Int64(1)], vec![Value::Int64(2)]]
    );
}

#[test]
fn the_first_open_of_a_process_recovers_each_engines_committed_files() {
    let dir = TempDir::new();
    let log = Arc::new(Log::default());
    let id = {
        let mut db = open(&dir.0, &log);
        run(
            &mut db,
            &[
                "CREATE TABLE f(a Int64) ENGINE = Files",
                "CREATE TABLE bt(a Int64)",
                "INSERT INTO f VALUES (7)",
            ],
        );
        table_id(&mut db, "f")
    };
    log.take();

    let data = dir.table_dir(id).join("data");
    let mut bytes = data.read().unwrap();
    bytes.extend_from_slice(&9i64.to_le_bytes());
    data.write(&bytes).unwrap();

    let mut a = open(&dir.0, &log);
    assert_eq!(
        log.take(),
        ["recover [\"f\"]"],
        "recover is called with the engine's tables only"
    );
    assert_eq!(
        data.len().unwrap(),
        8,
        "the file is cut back to its committed length"
    );
    assert_eq!(rows(&mut a, "SELECT a FROM f"), [vec![Value::Int64(7)]]);

    let b = open(&dir.0, &log);
    assert!(
        log.take().is_empty(),
        "a later connection of the process does not repair again"
    );
    drop((a, b));
    let _c = open(&dir.0, &log);
    assert_eq!(
        log.take(),
        ["recover [\"f\"]"],
        "an open after every connection closed repairs again"
    );
}

#[test]
fn change_table_brings_the_rows_in_line_through_the_engine() {
    let dir = TempDir::new();
    let log = Arc::new(Log::default());
    let mut db = open(&dir.0, &log);
    run(&mut db, &["CREATE TABLE f(a Int64) ENGINE = Files"]);
    log.take();
    run(&mut db, &["CHANGE TABLE f ADD COLUMN b Int64 NULL"]);
    assert_eq!(log.take(), ["schema_changed f 2"]);
    run(&mut db, &["CHANGE TABLE f RENAME COLUMN b TO c"]);
    assert_eq!(
        log.take(),
        [
            "column_mutation [\"a\", \"b\"] -> [\"a\", \"c\"]",
            "schema_changed f 2"
        ]
    );
    run(&mut db, &["CHANGE TABLE f DROP COLUMN c"]);
    assert_eq!(
        log.take(),
        [
            "column_mutation [\"a\", \"c\"] -> [\"a\"]",
            "schema_changed f 1"
        ]
    );
    run(&mut db, &["RENAME TABLE f TO g"]);
    assert!(
        log.take().is_empty(),
        "a rename of the table changes no stored row"
    );
    let id = table_id(&mut db, "g");
    assert!(
        dir.table_dir(id).exists(),
        "the directory is named by the id"
    );
}

#[test]
fn a_table_learns_its_new_definition() {
    let dir = TempDir::new();
    let log = Arc::new(Log::default());
    let mut db = open(&dir.0, &log);
    run(
        &mut db,
        &[
            "CREATE TABLE f(a Int64) ENGINE = Files",
            "INSERT INTO f VALUES (1)",
        ],
    );
    log.take();
    run(&mut db, &["CHANGE TABLE f ADD COLUMN b Int64 NULL"]);
    assert_eq!(log.take(), ["schema_changed f 2"]);
    run(&mut db, &["RENAME TABLE f TO g"]);
    assert_eq!(log.take(), Vec::<String>::new());
    assert_eq!(
        rows(&mut db, "SELECT a, b FROM g"),
        [vec![Value::Int64(1), Value::Null]]
    );
}

#[test]
fn per_sql_database_head_and_data_files_lifecycle() {
    let dir = TempDir::new();
    {
        let mut db = coordinator::Connection::open(&dir.0).unwrap();
        assert!(dir.0.join("system-head.cdb").is_file());
        assert!(dir.0.join("default-head.cdb").is_file());
        assert!(!dir.0.join("default-data-1.cdb").exists());

        db.execute("CREATE DATABASE test").unwrap();
        assert!(dir.0.join("test-head.cdb").is_file());
        assert!(
            !dir.0.join("test-data-1.cdb").exists(),
            "empty SQL database must not create test-data-1.cdb yet"
        );

        db.execute(
            "CREATE TABLE test.items (id UInt64, name String) ENGINE = MergeColumns ORDER BY id",
        )
        .unwrap();
        assert!(
            !dir.0.join("test-data-1.cdb").exists(),
            "DDL alone must stay in test-head.cdb"
        );

        db.execute("INSERT INTO test.items VALUES (1, 'one'), (2, 'two')")
            .unwrap();
        assert!(
            dir.0.join("test-data-1.cdb").is_file(),
            "table data must be stored in test-data-1.cdb"
        );
        assert!(
            !dir.0.join("default-data-1.cdb").exists(),
            "writing to test must not create default-data-1.cdb"
        );
    }

    // Reopen fresh from disk, verify data survives, then DROP DATABASE test SYNC cleans files.
    {
        let mut db = coordinator::Connection::open(&dir.0).unwrap();
        let got = db
            .query("SELECT id, name FROM test.items ORDER BY id")
            .unwrap()
            .rows;
        assert_eq!(
            got,
            vec![
                vec![Value::UInt64(1), Value::String(b"one".to_vec().into())],
                vec![Value::UInt64(2), Value::String(b"two".to_vec().into())],
            ]
        );

        db.execute("DROP DATABASE test SYNC").unwrap();
        assert!(!dir.0.join("test-head.cdb").exists());
        assert!(!dir.0.join("test-data-1.cdb").exists());
        assert!(dir.0.join("system-head.cdb").is_file());
        assert!(dir.0.join("default-head.cdb").is_file());
    }
}
