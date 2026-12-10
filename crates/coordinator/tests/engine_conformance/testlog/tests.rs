use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use coordinator::ErrorCode;
use coordinator_blocks::{HEADER_SIZE, read_block};
use coordinator_engine::{Engine, EngineRegistry, builtin_registry};
use coordinator_files::{DatabaseDir, FileStore};
use coordinator_types::Value;

use super::{ENGINE_NAME, TestLog};

/** A virtual file path inside a segmented `DatabaseDir` (`<db>-head.cdb` / `<db>-data-N.cdb`). */
struct StoredFile {
    database: PathBuf,
    rel: String,
}

impl StoredFile {
    fn read(&self) -> Vec<u8> {
        let store = DatabaseDir::open(&self.database).expect("open store");
        let file = store.open_read(&self.rel).expect("the column file");
        let len = file.len().expect("file len") as usize;
        let mut buf = vec![0u8; len];
        if len > 0 {
            file.read_exact_at(&mut buf, 0).expect("read column file");
        }
        buf
    }

    fn write(&self, bytes: &[u8]) {
        let store = DatabaseDir::open(&self.database).expect("open store");
        let file = store.create(&self.rel).expect("create file");
        file.write_all_at(bytes, 0).expect("write file");
        file.sync().expect("sync file");
    }

    fn set_len(&self, len: u64) {
        let store = DatabaseDir::open(&self.database).expect("open store");
        let file = store.open(&self.rel).expect("open file");
        file.set_len(len).expect("cut the file");
        file.sync().expect("sync file");
    }

    fn exists(&self) -> bool {
        DatabaseDir::open(&self.database)
            .and_then(|store| store.exists(&self.rel))
            .unwrap_or(false)
    }

    fn with_file_name(&self, name: &str) -> Self {
        let rel = match self.rel.rsplit_once('/') {
            Some((parent, _)) => format!("{parent}/{name}"),
            None => name.to_owned(),
        };
        Self {
            database: self.database.clone(),
            rel,
        }
    }
}

/** A database directory under the temp dir, removed on drop. */
struct TempDb(PathBuf);

impl TempDb {
    fn new() -> TempDb {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "coordinator_testlog_{}_{n}_{nanos}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        TempDb(path)
    }

    /** A connection to the database. */
    fn open(&self) -> Box<dyn Engine> {
        coordinator_engine::open_with(&self.0, registry()).expect("open the database")
    }

    /**
     * The file of the column at `position` of the database's one `TestLog` table: its
     * catalog UUID directory inside `<db>-head.cdb` / `<db>-data-N.cdb`.
     */
    fn column_file(&self, position: usize) -> StoredFile {
        let mut db = self.open();
        let result = db.query("SELECT to_string(uuid) FROM system.table_catalog WHERE database_name = 'default' AND object_name = 't'").unwrap();
        let Value::String(uuid) = &result.rows[0][0] else {
            panic!("UUID text")
        };
        let table_dir = coordinator_types::table_data_path(
            coordinator_types::parse_uuid(std::str::from_utf8(uuid).unwrap()).unwrap(),
        );
        StoredFile {
            database: self.0.clone(),
            rel: format!("{table_dir}/c{position}.bin"),
        }
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/** The built-in registry with `TestLog`. */
fn registry() -> Arc<EngineRegistry> {
    let mut registry = builtin_registry();
    registry
        .register(Arc::new(TestLog))
        .expect("a new engine name");
    Arc::new(registry)
}

/** The rows of `sql`, each as its values' `{:?}`. */
fn rows(db: &mut Box<dyn Engine>, sql: &str) -> Vec<String> {
    let result = db.query(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    result.rows.iter().map(|row| format!("{row:?}")).collect()
}

/** The code `sql` fails with. */
fn fails(db: &mut Box<dyn Engine>, sql: &str) -> (ErrorCode, String) {
    match db.execute(sql) {
        Ok(()) => panic!("{sql}: succeeded"),
        Err(e) => (e.error_code(), e.message().to_string()),
    }
}

/** The row counts of the blocks of the column file at `path`, in order. */
fn block_rows(path: &StoredFile) -> Vec<u32> {
    let bytes = path.read();
    let mut at = 0;
    let mut counts = Vec::new();
    while at < bytes.len() {
        let mut data = Vec::new();
        at += read_block(&bytes[at..], &mut data).expect("an intact block");
        counts.push(u32::from_le_bytes(
            data[..4].try_into().expect("a row count"),
        ));
    }
    counts
}

#[test]
fn engine_arguments_are_refused() {
    let mut db = coordinator_engine::open_in_memory_with(registry()).expect("open in memory");
    let (code, message) = fails(
        &mut db,
        &format!("CREATE TABLE t(a Int64) ENGINE = {ENGINE_NAME}(1)"),
    );
    assert_eq!(code, ErrorCode::InvalidEngineArguments);
    assert_eq!(
        message,
        format!("table engine {ENGINE_NAME} takes no arguments: t")
    );
}

#[test]
fn an_unknown_setting_is_refused() {
    let mut db = coordinator_engine::open_in_memory_with(registry()).expect("open in memory");
    let sql = format!(
        "CREATE TABLE t(a Int64) ENGINE = {ENGINE_NAME} SETTINGS max_block_rows = 4, max_rows = 5"
    );
    let (code, message) = fails(&mut db, &sql);
    assert_eq!(code, ErrorCode::UnknownSetting);
    assert_eq!(
        message,
        format!("unknown setting max_rows of table engine {ENGINE_NAME}: t")
    );
}

#[test]
fn a_bad_max_block_rows_is_refused() {
    let mut db = coordinator_engine::open_in_memory_with(registry()).expect("open in memory");
    for value in ["0", "-1", "1.5", "1e3", "1048577", "'8'", "NULL", "true"] {
        let sql = format!(
            "CREATE TABLE t(a Int64) ENGINE = {ENGINE_NAME} SETTINGS max_block_rows = {value}"
        );
        let (code, message) = fails(&mut db, &sql);
        assert_eq!(code, ErrorCode::InvalidSettingValue, "{value}");
        assert_eq!(
            message,
            format!(
                "setting max_block_rows of table engine {ENGINE_NAME} takes an integer from 1 to 1048576, not {value}: t"
            )
        );
    }
    // The last value of a setting given twice is the one kept; each is checked.
    let sql = format!(
        "CREATE TABLE t(a Int64) ENGINE = {ENGINE_NAME} SETTINGS max_block_rows = 2, max_block_rows = 0"
    );
    assert_eq!(fails(&mut db, &sql).0, ErrorCode::InvalidSettingValue);
    db.execute(&format!(
        "CREATE TABLE t(a Int64) ENGINE = {ENGINE_NAME} SETTINGS max_block_rows = 1048576"
    ))
    .expect("the largest value");
}

#[test]
fn max_block_rows_cuts_writes_into_blocks() {
    let dir = TempDb::new();
    let mut db = dir.open();
    db.execute(&format!(
        "CREATE TABLE t(a Int64, b String) ENGINE = {ENGINE_NAME} SETTINGS max_block_rows = 3"
    ))
    .expect("create");
    db.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e'), (6, 'f'), (7, 'g'), (8, 'h')")
        .expect("eight rows");
    db.execute("INSERT INTO t VALUES (9, 'i')")
        .expect("one more");
    assert_eq!(block_rows(&dir.column_file(0)), [3, 3, 2, 1]);
    assert_eq!(block_rows(&dir.column_file(1)), [3, 3, 2, 1]);
    drop(db);
    // The setting is kept with the table, so a reopened table writes blocks of 3 rows.
    let mut db = dir.open();
    db.execute("INSERT INTO t SELECT a + 9, b FROM t WHERE a <= 4")
        .expect("four more");
    assert_eq!(block_rows(&dir.column_file(0)), [3, 3, 2, 1, 3, 1]);
    let all = rows(&mut db, "SELECT a FROM t");
    assert_eq!(
        all,
        (1..=13)
            .map(|a| format!("[Int64({a})]"))
            .collect::<Vec<_>>()
    );
}

#[test]
fn a_flipped_byte_reads_as_a_checksum_mismatch() {
    let dir = TempDb::new();
    let mut db = dir.open();
    db.execute(&format!(
        "CREATE TABLE t(a Int64, b String) ENGINE = {ENGINE_NAME}"
    ))
    .expect("create");
    db.execute("INSERT INTO t VALUES (1, 'one'), (2, 'two')")
        .expect("insert");
    drop(db);
    let path = dir.column_file(1);
    let mut bytes = path.read();
    bytes[HEADER_SIZE + 2] ^= 0x10;
    path.write(&bytes);
    let mut db = dir.open();
    assert_eq!(
        fails(&mut db, "SELECT * FROM t").0,
        ErrorCode::ChecksumDoesntMatch
    );
    // The undamaged column alone cannot be read apart: a scan reads whole rows.
    assert_eq!(
        fails(&mut db, "SELECT a FROM t").0,
        ErrorCode::ChecksumDoesntMatch
    );
}

#[test]
fn a_file_shorter_than_its_record_is_a_format_error() {
    let dir = TempDb::new();
    let mut db = dir.open();
    db.execute(&format!("CREATE TABLE t(a Int64) ENGINE = {ENGINE_NAME}"))
        .expect("create");
    db.execute("INSERT INTO t VALUES (1), (2)").expect("insert");
    drop(db);
    let path = dir.column_file(0);
    let len = path.read().len() as u64;
    path.set_len(len - 1);
    let mut db = dir.open();
    assert_eq!(fails(&mut db, "SELECT * FROM t").0, ErrorCode::FormatError);
    // A write refuses to append after the damage instead of leaving a gap.
    assert_eq!(
        fails(&mut db, "INSERT INTO t VALUES (3)").0,
        ErrorCode::FormatError
    );
}

#[test]
fn recovery_cuts_what_no_record_names() {
    let dir = TempDb::new();
    let mut db = dir.open();
    db.execute(&format!(
        "CREATE TABLE t(a Int64, b Nullable(String)) ENGINE = {ENGINE_NAME}"
    ))
    .expect("create");
    db.execute("INSERT INTO t VALUES (1, NULL), (2, 'x')")
        .expect("insert");
    drop(db);
    let path = dir.column_file(0);
    let committed = path.read();
    // What a crash leaves: a block past the record, and a file no record names.
    let mut grown = committed.clone();
    grown.extend_from_slice(&committed);
    path.write(&grown);
    let stray = path.with_file_name("stray.tmp");
    stray.write(b"left over");
    let mut db = dir.open();
    assert_eq!(path.read(), committed);
    assert!(!stray.exists());
    let want = [
        vec![Value::Int64(1), Value::Null],
        vec![Value::Int64(2), Value::string("x")],
    ];
    assert_eq!(
        rows(&mut db, "SELECT a, b FROM t"),
        want.iter()
            .map(|row| format!("{row:?}"))
            .collect::<Vec<_>>()
    );
    db.execute("INSERT INTO t VALUES (3, 'y')")
        .expect("append after recovery");
    assert_eq!(rows(&mut db, "SELECT count() FROM t"), ["[UInt64(3)]"]);
}

#[test]
fn a_failed_statement_leaves_the_files_as_committed() {
    let dir = TempDb::new();
    let mut db = dir.open();
    db.execute(&format!(
        "CREATE TABLE t(a Int64, CONSTRAINT small CHECK (a < 4)) ENGINE = {ENGINE_NAME}"
    ))
    .expect("create");
    db.execute("INSERT INTO t VALUES (1)").expect("insert");
    let committed = dir.column_file(0).read();
    let err = db
        .execute("INSERT INTO t VALUES (2), (3), (4)")
        .unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::CheckViolation);
    assert_eq!(dir.column_file(0).read(), committed);
    assert_eq!(rows(&mut db, "SELECT a FROM t"), ["[Int64(1)]"]);
    assert_eq!(
        rows(&mut db, "SELECT count() FROM t"),
        [format!("{:?}", vec![Value::UInt64(1)])]
    );
}

#[test]
fn a_create_a_failed_ctas_undid_leaves_no_write_state() {
    let mut db = coordinator_engine::open_in_memory_with(registry()).expect("open in memory");
    db.execute("CREATE TABLE s(n Int64); INSERT INTO s VALUES (1), (2)")
        .expect("the source");
    let failed =
        format!("CREATE TABLE v ENGINE = {ENGINE_NAME} AS SELECT n, 1 % (n - 2) AS b FROM s");
    let err = db.execute(&failed).unwrap_err();
    assert_eq!(err.error_code(), ErrorCode::IllegalDivision);
    // The undone table's id is taken again, by a table of other columns.
    for sql in [
        format!("CREATE TABLE v(s String) ENGINE = {ENGINE_NAME}"),
        "INSERT INTO v VALUES ('x')".to_string(),
    ] {
        db.execute(&sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(
        rows(&mut db, "SELECT * FROM v"),
        [format!("{:?}", [Value::string("x")])]
    );
}
