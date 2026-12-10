/*! Metadata fault injection, delayed deletion, and filesystem/model agreement. */
use crate::{
    AtomicCatalog, BindPurpose, Catalog, ColumnExpression, ColumnTypeInference, StorageBinder,
    StorageBinding, TableDef, TemporaryCatalog,
};
use coordinator_files::{DiskFiles, FileStore, MemFiles, StoreCaches, StoreFile};
use coordinator_snapshot::SnapshotPins;
use coordinator_sql::{CreateIndex, Expr, Statement, StorageClause, parse};
use coordinator_types::{
    DataType, DatabaseId, Error, ErrorCode, Result, Value, new_uuid, table_data_path,
};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
struct Binder;
impl StorageBinder for Binder {
    fn bind(
        &self,
        _table: &TableDef,
        _clause: Option<&StorageClause>,
        _purpose: BindPurpose<'_>,
    ) -> Result<StorageBinding> {
        Ok(StorageBinding {
            engine: "Test".into(),
            own_files: true,
            ..StorageBinding::default()
        })
    }
    fn bind_index(&self, _table: &TableDef, _index: &CreateIndex) -> Result<()> {
        Ok(())
    }
}
struct Inference;
impl ColumnTypeInference for Inference {
    fn expression_type(
        &self,
        _table: &TableDef,
        _untyped: &[usize],
        _expr: ColumnExpression<'_>,
    ) -> Result<Option<DataType>> {
        Ok(Some(DataType::Int64))
    }
    fn default_value(
        &self,
        _table: &TableDef,
        _expr: &Expr,
        _ty: &DataType,
    ) -> Result<Option<Value>> {
        Ok(None)
    }
    fn check_aggregate_states(&self, _ty: &DataType) -> Result<()> {
        Ok(())
    }
}
fn open(files: Arc<dyn FileStore>, root: Option<PathBuf>) -> Arc<AtomicCatalog> {
    AtomicCatalog::open(files, root, Arc::new(Binder), Arc::new(Inference)).unwrap()
}
fn create(
    catalog: &AtomicCatalog,
    database: DatabaseId,
    name: &str,
    uuid: u128,
) -> Result<TableDef> {
    let sql = format!(
        "CREATE TABLE `{name}` UUID '{}' (k Int64) ENGINE = Test",
        coordinator_types::uuid_text(uuid)
    );
    let ast = parse(&sql)?;
    let Statement::CreateTable(table) = &ast.statements[0] else {
        unreachable!()
    };
    catalog.create_table(database, table)
}
fn database(catalog: &AtomicCatalog, name: &str) -> DatabaseId {
    catalog
        .create_database(&coordinator_sql::CreateDatabase {
            name: name.into(),
            uuid: None,
            if_not_exists: false,
        })
        .unwrap()
}
fn snapshot(catalog: &AtomicCatalog) -> crate::CatalogSnapshot {
    catalog.snapshot(DatabaseId::DEFAULT, &TemporaryCatalog::default())
}

#[test]
fn a_dropped_default_can_be_recreated_and_startup_assigns_it_a_new_identity() {
    let dir = Directory::new();
    let catalog = open(Arc::new(DiskFiles::new(&dir.0)), Some(dir.0.clone()));
    let original = snapshot(&catalog).db_of_schema("default").unwrap().unwrap();
    catalog.drop_database(original, true).unwrap();
    assert!(
        snapshot(&catalog)
            .db_of_schema("default")
            .unwrap()
            .is_none()
    );
    let replacement = catalog
        .create_database(&coordinator_sql::CreateDatabase {
            name: "default".into(),
            if_not_exists: false,
            uuid: Some(777),
        })
        .unwrap();
    assert_ne!(original, replacement);
    drop(catalog);

    let catalog = open(Arc::new(DiskFiles::new(&dir.0)), Some(dir.0.clone()));
    assert_eq!(
        snapshot(&catalog).db_of_schema("default").unwrap(),
        Some(replacement)
    );
    catalog.drop_database(replacement, true).unwrap();
    drop(catalog);

    let catalog = open(Arc::new(DiskFiles::new(&dir.0)), Some(dir.0.clone()));
    let bootstrapped = snapshot(&catalog).db_of_schema("default").unwrap().unwrap();
    assert_ne!(bootstrapped, original);
    assert_ne!(bootstrapped, replacement);
    drop(catalog);
    let catalog = open(Arc::new(DiskFiles::new(&dir.0)), Some(dir.0.clone()));
    assert_eq!(
        snapshot(&catalog).db_of_schema("default").unwrap(),
        Some(bootstrapped)
    );
    assert_eq!(
        catalog
            .drop_database(DatabaseId::SYSTEM, true)
            .unwrap_err()
            .error_code(),
        ErrorCode::ReadOnly
    );
}

fn create_view(catalog: &AtomicCatalog, name: &str, uuid: u128) -> Result<()> {
    let ast = parse(&format!(
        "CREATE VIEW `{name}` UUID '{}' AS SELECT 1",
        coordinator_types::uuid_text(uuid)
    ))?;
    let Statement::CreateView(view) = &ast.statements[0] else {
        unreachable!()
    };
    catalog.create_view(DatabaseId::DEFAULT, view, "default")
}

#[test]
fn explicit_uuids_are_unique_across_databases_tables_views_and_temporary_tables() {
    let dir = Directory::new();
    let files: Arc<dyn FileStore> = Arc::new(DiskFiles::new(&dir.0));
    let catalog = open(files.clone(), Some(dir.0.clone()));
    create(&catalog, DatabaseId::DEFAULT, "t", 77).unwrap();
    create_view(&catalog, "v", 78).unwrap();
    let mut temporary = TemporaryCatalog::default();
    let ast = parse(&format!(
        "CREATE TEMPORARY TABLE q UUID '{}' (k Int64) ENGINE = Test",
        coordinator_types::uuid_text(79)
    ))
    .unwrap();
    let Statement::CreateTable(temp) = &ast.statements[0] else {
        unreachable!()
    };
    temporary.create_table(&catalog, temp).unwrap();
    let mut another_session = TemporaryCatalog::default();
    assert_eq!(
        another_session
            .create_table(&catalog, temp)
            .unwrap_err()
            .error_code(),
        ErrorCode::ObjectAlreadyExists
    );
    for uuid in [0, 1, 2, 77, 78, 79] {
        assert_eq!(
            create_view(&catalog, "collision", uuid)
                .unwrap_err()
                .error_code(),
            ErrorCode::ObjectAlreadyExists
        );
        assert_eq!(
            create(&catalog, DatabaseId::DEFAULT, "collision", uuid)
                .unwrap_err()
                .error_code(),
            ErrorCode::ObjectAlreadyExists
        );
        let database = coordinator_sql::CreateDatabase {
            name: "collision".into(),
            uuid: Some(uuid),
            if_not_exists: false,
        };
        assert_eq!(
            catalog.create_database(&database).unwrap_err().error_code(),
            ErrorCode::ObjectAlreadyExists
        );
        assert!(!files.exists("metadata/default/collision.sql").unwrap());
        assert!(!files.exists("metadata/collision.sql").unwrap());
    }
    catalog
        .drop_table(DatabaseId::DEFAULT, "t", false, false)
        .unwrap();
    assert_eq!(
        create_view(&catalog, "collision", 77)
            .unwrap_err()
            .error_code(),
        ErrorCode::ObjectAlreadyExists
    );
    assert!(files.is_dir(&table_data_path(77)).unwrap());
    assert!(snapshot(&catalog).view("v").unwrap().is_some());
}

#[test]
fn reopening_rejects_cross_kind_uuid_collisions_before_removing_data() {
    let dir = Directory::new();
    {
        let catalog = open(Arc::new(DiskFiles::new(&dir.0)), Some(dir.0.clone()));
        create(&catalog, DatabaseId::DEFAULT, "t", 77).unwrap();
        create_view(&catalog, "v", 78).unwrap();
    }
    let path = dir.0.join("metadata/default/v.sql");
    let text = std::fs::read_to_string(&path).unwrap().replace(
        &coordinator_types::uuid_text(78),
        &coordinator_types::uuid_text(77),
    );
    std::fs::write(path, text).unwrap();
    let error = AtomicCatalog::open(
        Arc::new(DiskFiles::new(&dir.0)),
        Some(dir.0.clone()),
        Arc::new(Binder),
        Arc::new(Inference),
    )
    .err()
    .unwrap();
    assert_eq!(error.error_code(), ErrorCode::FormatError);
    assert!(dir.0.join(table_data_path(77)).is_dir());
}

#[test]
fn database_data_paths_name_the_existing_shared_store_directory() {
    let dir = Directory::new();
    let catalog = open(Arc::new(DiskFiles::new(&dir.0)), Some(dir.0.clone()));
    database(&catalog, "other");
    let expected = dir.0.join("store/").to_string_lossy().into_owned();
    for info in snapshot(&catalog).databases() {
        assert_eq!(info.data_path, expected);
        assert!(std::path::Path::new(&info.data_path).is_dir());
        assert!(std::path::Path::new(&info.metadata_path).is_file());
    }
}

#[test]
fn metadata_and_uuid_directories_sync_each_changed_parent_before_publication() {
    let dir = Directory::new();
    let fault = Arc::new(Fault::default());
    let files = Arc::new(FaultFiles {
        inner: DiskFiles::new(&dir.0),
        fault: fault.clone(),
    });
    let catalog = open(files, Some(dir.0.clone()));
    {
        let operations = fault.operations.lock().unwrap();
        let root_sync = operations
            .iter()
            .position(|operation| operation == "sync_dir ")
            .unwrap();
        for path in ["metadata", "store", "metadata_dropped"] {
            assert!(
                operations
                    .iter()
                    .position(|operation| operation == &format!("create_dir {path}"))
                    .unwrap()
                    < root_sync
            );
        }
    }
    fault.operations.lock().unwrap().clear();
    create(&catalog, DatabaseId::DEFAULT, "t", 77).unwrap();
    let operations = fault.operations.lock().unwrap();
    let prefix_sync = operations
        .iter()
        .position(|operation| operation == "sync_dir store/000")
        .unwrap();
    let store_sync = operations
        .iter()
        .position(|operation| operation == "sync_dir store")
        .unwrap();
    let publish = operations
        .iter()
        .position(|operation| operation.ends_with(" metadata/default/t.sql"))
        .unwrap();
    assert!(
        prefix_sync < store_sync && store_sync < publish,
        "{operations:?}"
    );
}
#[derive(Default)]
struct Fault {
    calls: AtomicUsize,
    fail: AtomicUsize,
    crash: AtomicBool,
    operations: std::sync::Mutex<Vec<String>>,
}
impl Fault {
    fn tick(&self) -> Result<()> {
        let call = self.calls.fetch_add(1, Ordering::Relaxed) + 1;
        if self.fail.load(Ordering::Relaxed) == call {
            if self.crash.load(Ordering::Relaxed) {
                std::process::abort();
            }
            Err(Error::new(ErrorCode::IoError, "Injected metadata failure"))
        } else {
            Ok(())
        }
    }
    fn arm(&self, fail: usize) {
        self.calls.store(0, Ordering::Relaxed);
        self.fail.store(fail, Ordering::Relaxed);
    }
}
struct FaultFiles {
    inner: DiskFiles,
    fault: Arc<Fault>,
}
struct FaultFile {
    inner: Box<dyn StoreFile>,
    fault: Arc<Fault>,
}
impl StoreFile for FaultFile {
    fn len(&self) -> Result<u64> {
        self.inner.len()
    }
    fn read_exact_at(&self, data: &mut [u8], offset: u64) -> Result<()> {
        self.inner.read_exact_at(data, offset)
    }
    fn write_all_at(&self, data: &[u8], offset: u64) -> Result<()> {
        self.fault.tick()?;
        self.inner.write_all_at(data, offset)
    }
    fn set_len(&self, len: u64) -> Result<()> {
        self.fault.tick()?;
        self.inner.set_len(len)
    }
    fn sync(&self) -> Result<()> {
        self.fault.tick()?;
        self.inner.sync()
    }
}
impl FileStore for FaultFiles {
    fn remove_after_readers(&self, paths: Vec<String>) -> Result<()> {
        self.inner.remove_after_readers(paths)
    }
    fn open(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        Ok(Box::new(FaultFile {
            inner: self.inner.open(path)?,
            fault: Arc::clone(&self.fault),
        }))
    }
    fn create(&self, path: &str) -> Result<Box<dyn StoreFile>> {
        self.fault.tick()?;
        Ok(Box::new(FaultFile {
            inner: self.inner.create(path)?,
            fault: Arc::clone(&self.fault),
        }))
    }
    fn exists(&self, path: &str) -> Result<bool> {
        self.inner.exists(path)
    }
    fn is_dir(&self, path: &str) -> Result<bool> {
        self.inner.is_dir(path)
    }
    fn list(&self, path: &str) -> Result<Vec<String>> {
        self.inner.list(path)
    }
    fn snapshots(&self) -> &Arc<SnapshotPins> {
        self.inner.snapshots()
    }
    fn caches(&self) -> &Arc<StoreCaches> {
        self.inner.caches()
    }
    fn create_dir(&self, path: &str) -> Result<()> {
        self.fault
            .operations
            .lock()
            .unwrap()
            .push(format!("create_dir {path}"));
        self.fault.tick()?;
        self.inner.create_dir(path)
    }
    fn remove_file(&self, path: &str) -> Result<()> {
        self.fault.tick()?;
        self.inner.remove_file(path)
    }
    fn remove_dir(&self, path: &str) -> Result<()> {
        self.fault.tick()?;
        self.inner.remove_dir(path)
    }
    fn rename(&self, from: &str, to: &str) -> Result<()> {
        self.fault
            .operations
            .lock()
            .unwrap()
            .push(format!("rename {from} {to}"));
        self.fault.tick()?;
        self.inner.rename(from, to)
    }
    fn rename_new(&self, from: &str, to: &str) -> Result<()> {
        self.fault
            .operations
            .lock()
            .unwrap()
            .push(format!("rename_new {from} {to}"));
        self.fault.tick()?;
        self.inner.rename_new(from, to)
    }
    fn hard_link(&self, from: &str, to: &str) -> Result<()> {
        self.fault.tick()?;
        self.inner.hard_link(from, to)
    }
    fn rename_dir(&self, from: &str, to: &str) -> Result<()> {
        self.fault.tick()?;
        self.inner.rename_dir(from, to)
    }
    fn sync_dir(&self, path: &str) -> Result<()> {
        self.fault
            .operations
            .lock()
            .unwrap()
            .push(format!("sync_dir {path}"));
        self.fault.tick()?;
        self.inner.sync_dir(path)
    }
    fn assign_path_owner(&self, path: &str, db_prefix: &str) -> Result<()> {
        self.inner.assign_path_owner(path, db_prefix)
    }
    fn path_owner(&self, path: &str) -> Option<String> {
        self.inner.path_owner(path)
    }
}
struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        let path =
            std::env::temp_dir().join(format!("coordinator-metadata-{}", new_uuid().unwrap()));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn every_create_write_fault_leaves_a_loadable_catalog_matching_the_published_state() {
    for failure in 1..=14 {
        let dir = Directory::new();
        let fault = Arc::new(Fault::default());
        let files = Arc::new(FaultFiles {
            inner: DiskFiles::new(&dir.0),
            fault: Arc::clone(&fault),
        });
        let catalog = open(files.clone(), Some(dir.0.clone()));
        fault.arm(failure);
        let result = create(&catalog, DatabaseId::DEFAULT, "New table", 77);
        if let Err(error) = &result {
            assert_eq!(error.error_code(), ErrorCode::IoError);
        }
        let published = snapshot(&catalog).table("New table").unwrap().is_some();
        fault.arm(0);
        drop(catalog);
        drop(files);
        let reopened = open(Arc::new(DiskFiles::new(&dir.0)), Some(dir.0.clone()));
        assert_eq!(
            snapshot(&reopened).table("New table").unwrap().is_some(),
            published,
            "failure {failure}"
        );
        assert_eq!(
            dir.0.join(table_data_path(77)).exists(),
            published,
            "orphan at {failure}"
        );
    }
}

#[test]
fn database_drop_faults_resume_before_another_name_can_reuse_the_database() {
    for failure in 1..=24 {
        let dir = Directory::new();
        let fault = Arc::new(Fault::default());
        let files = Arc::new(FaultFiles {
            inner: DiskFiles::new(&dir.0),
            fault: Arc::clone(&fault),
        });
        let catalog = open(files.clone(), Some(dir.0.clone()));
        let db = database(&catalog, "To drop");
        create(&catalog, db, "a", 71).unwrap();
        create(&catalog, db, "b", 72).unwrap();
        fault.arm(failure);
        let result = catalog.drop_database(db, false);
        if let Err(error) = result {
            assert_eq!(error.error_code(), ErrorCode::IoError);
        }
        let published = snapshot(&catalog)
            .db_of_schema("To drop")
            .unwrap()
            .is_some();
        fault.arm(0);
        drop(catalog);
        drop(files);
        let reopened = open(Arc::new(DiskFiles::new(&dir.0)), Some(dir.0.clone()));
        let state = snapshot(&reopened);
        assert_eq!(
            state.db_of_schema("To drop").unwrap().is_some(),
            published,
            "failure {failure}"
        );
        assert_eq!(
            state.table_by_uuid(71).is_some(),
            published,
            "failure {failure}"
        );
        assert_eq!(
            state.table_by_uuid(72).is_some(),
            published,
            "failure {failure}"
        );
    }
}

#[test]
fn normal_drop_waits_for_both_480_seconds_and_the_existing_reader() {
    let files = Arc::new(MemFiles::new());
    let catalog = open(files.clone(), Some(PathBuf::from("/server")));
    create(&catalog, DatabaseId::DEFAULT, "t", 77).unwrap();
    let reader = files.snapshots().pin();
    catalog
        .drop_table(DatabaseId::DEFAULT, "t", false, false)
        .unwrap();
    assert!(snapshot(&catalog).table("t").unwrap().is_none());
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    catalog.collect_dropped_at(u64::MAX).unwrap();
    assert!(files.is_dir(&table_data_path(77)).unwrap());
    drop(reader);
    catalog.collect_dropped_at(now + 478).unwrap();
    assert!(files.is_dir(&table_data_path(77)).unwrap());
    catalog.collect_dropped_at(now + 481).unwrap();
    assert!(!files.is_dir(&table_data_path(77)).unwrap());
    assert!(files.list("metadata_dropped").unwrap().is_empty());
}

#[test]
fn seeded_create_drop_and_cross_database_rename_match_files_after_every_reopen() {
    let dir = Directory::new();
    let mut catalog = open(Arc::new(DiskFiles::new(&dir.0)), Some(dir.0.clone()));
    let dbs = [DatabaseId::DEFAULT, database(&catalog, "Other database")];
    let mut model = BTreeMap::new();
    let mut random = 19u64;
    let mut next_uuid = 100;
    for step in 0..180 {
        random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
        let db = dbs[(random as usize >> 9) % 2];
        let name = format!("table {}", (random >> 20) % 9);
        let key = (db, name.clone());
        match random % 3 {
            0 if !model.contains_key(&key) => {
                create(&catalog, db, &name, next_uuid).unwrap();
                model.insert(key, next_uuid);
                next_uuid += 1;
            }
            1 => {
                catalog.drop_table(db, &name, true, true).unwrap();
                model.remove(&key);
            }
            2 if model.contains_key(&key) => {
                let target = (
                    dbs[(random as usize >> 13) % 2],
                    format!("table {}", (random >> 28) % 9),
                );
                if !model.contains_key(&target) {
                    catalog
                        .rename_table(db, &name, target.0, &target.1)
                        .unwrap();
                    let uuid = model.remove(&key).unwrap();
                    model.insert(target, uuid);
                }
            }
            _ => {}
        }
        drop(catalog);
        catalog = open(Arc::new(DiskFiles::new(&dir.0)), Some(dir.0.clone()));
        let state = snapshot(&catalog);
        let mut actual = BTreeMap::new();
        for db in dbs {
            for table in state.tables_in(db).unwrap() {
                actual.insert((db, table.name.clone()), table.storage.table_id);
            }
        }
        assert_eq!(actual, model, "step {step}");
    }
}

#[test]
fn every_rename_and_drop_write_fault_replays_its_published_decision() {
    for drop_table in [false, true] {
        for failure in 1..=18 {
            let dir = Directory::new();
            let fault = Arc::new(Fault::default());
            let files = Arc::new(FaultFiles {
                inner: DiskFiles::new(&dir.0),
                fault: Arc::clone(&fault),
            });
            let catalog = open(files.clone(), Some(dir.0.clone()));
            let other = database(&catalog, "other");
            create(&catalog, DatabaseId::DEFAULT, "t", 77).unwrap();
            fault.arm(failure);
            let result = if drop_table {
                catalog.drop_table(DatabaseId::DEFAULT, "t", false, false)
            } else {
                catalog.rename_table(DatabaseId::DEFAULT, "t", other, "renamed")
            };
            if let Err(error) = result {
                assert_eq!(error.error_code(), ErrorCode::IoError);
            }
            let before = snapshot(&catalog);
            let old_name = before.table("t").unwrap().is_some();
            let new_name = before.table_in(other, "renamed").unwrap().is_some();
            fault.arm(0);
            drop(catalog);
            drop(files);
            let reopened = open(Arc::new(DiskFiles::new(&dir.0)), Some(dir.0.clone()));
            let state = snapshot(&reopened);
            assert_eq!(
                state.table("t").unwrap().is_some(),
                old_name,
                "drop={drop_table} failure={failure}"
            );
            assert_eq!(
                state.table_in(other, "renamed").unwrap().is_some(),
                new_name,
                "drop={drop_table} failure={failure}"
            );
            assert!(
                dir.0.join(table_data_path(77)).is_dir(),
                "delayed drop preserves data"
            );
        }
    }
}

#[test]
#[ignore = "subprocess helper for metadata crash recovery"]
fn metadata_crash_child() {
    let path = PathBuf::from(std::env::var_os("COORDINATOR_METADATA_CRASH_DIR").unwrap());
    let operation = std::env::var("COORDINATOR_METADATA_CRASH_OP").unwrap();
    let step: usize = std::env::var("COORDINATOR_METADATA_CRASH_STEP")
        .unwrap()
        .parse()
        .unwrap();
    let fault = Arc::new(Fault::default());
    let files = Arc::new(FaultFiles {
        inner: DiskFiles::new(&path),
        fault: Arc::clone(&fault),
    });
    let catalog = open(files, Some(path));
    let other = snapshot(&catalog).db_of_schema("other").unwrap().unwrap();
    fault.crash.store(true, Ordering::Relaxed);
    fault.arm(step);
    match operation.as_str() {
        "create" => {
            create(&catalog, DatabaseId::DEFAULT, "t", 77).unwrap();
        }
        "rename" => {
            catalog
                .rename_table(DatabaseId::DEFAULT, "t", other, "moved")
                .unwrap();
        }
        "drop" => {
            catalog
                .drop_table(DatabaseId::DEFAULT, "t", false, false)
                .unwrap();
        }
        "database" => {
            catalog.drop_database(other, false).unwrap();
        }
        _ => unreachable!(),
    }
}

#[test]
fn process_abort_at_each_metadata_write_step_recovers_complete_objects() {
    for operation in ["create", "rename", "drop", "database"] {
        for step in 1..=16 {
            let dir = Directory::new();
            let catalog = open(Arc::new(DiskFiles::new(&dir.0)), Some(dir.0.clone()));
            let other = database(&catalog, "other");
            if operation != "create" {
                create(
                    &catalog,
                    if operation == "database" {
                        other
                    } else {
                        DatabaseId::DEFAULT
                    },
                    "t",
                    77,
                )
                .unwrap();
            }
            drop(catalog);
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "atomic_tests::metadata_crash_child", "--ignored"])
                .env("COORDINATOR_METADATA_CRASH_DIR", &dir.0)
                .env("COORDINATOR_METADATA_CRASH_OP", operation)
                .env("COORDINATOR_METADATA_CRASH_STEP", step.to_string())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status()
                .unwrap();
            if !status.success() {
                assert!(
                    status.code().is_none(),
                    "{operation}/{step}: child failed without aborting: {status}"
                );
            }
            let catalog = open(Arc::new(DiskFiles::new(&dir.0)), Some(dir.0.clone()));
            let state = snapshot(&catalog);
            let original = state.table("t").unwrap().is_some();
            let moved = state.table_in(other, "moved").unwrap().is_some();
            match operation {
                "rename" => assert_ne!(original, moved, "rename/{step}: exactly one name survives"),
                "database" => assert_eq!(
                    state.db_of_schema("other").unwrap().is_some(),
                    state.table_in(other, "t").unwrap().is_some(),
                    "database/{step}"
                ),
                _ => {}
            }
            if state.table_by_uuid(77).is_some() {
                assert!(
                    dir.0.join(table_data_path(77)).is_dir(),
                    "{operation}/{step}: live table lost its data directory"
                );
            }
            if operation == "create" {
                assert_eq!(
                    original,
                    dir.0.join(table_data_path(77)).is_dir(),
                    "create/{step}: unpublished directory must be removed"
                );
            }
        }
    }
}
