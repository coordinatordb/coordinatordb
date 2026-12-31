/*!
 * Unit tests of the system tables over a counting [`SystemContext`]: the schemas are
 * well formed, a filter on the key columns asks the context only about the objects it
 * names, an unread column is never computed, and filtered or projected rows equal the
 * matching cells of the full rows.
 */

use std::cell::RefCell;
use std::collections::HashMap;

use coordinator_catalog::{Catalog, StorageBinding, TableDef, ViewDef};
use coordinator_sql::Setting;
use coordinator_types::{DataType, DatabaseId, Result, Row, Value};

use crate::{
    PartSizes, SystemContext, SystemFilter, SystemPart, SystemScan, SystemTableId, Totals, all,
    lookup,
};

/** A database catalog that records full listings independently from keyed lookups. */
struct TestCatalog {
    databases: Vec<coordinator_types::DatabaseInfo>,
    tables: Vec<HashMap<String, TableDef>>,
    views: Vec<HashMap<String, ViewDef>>,
    listings: RefCell<Vec<usize>>,
}

impl TestCatalog {
    fn new(names: &[&str]) -> TestCatalog {
        let mut names: Vec<_> = names
            .iter()
            .map(|name| match *name {
                "default" => "default",
                "temp" => "",
                name => name,
            })
            .collect();
        if !names.contains(&"system") {
            names.push("system");
        }
        let databases = names
            .iter()
            .enumerate()
            .map(|(index, name)| {
                let id = match *name {
                    "default" => DatabaseId::DEFAULT,
                    "system" => DatabaseId::SYSTEM,
                    "" => DatabaseId::TEMPORARY,
                    _ => DatabaseId(index as u128 + 10),
                };
                coordinator_types::DatabaseInfo {
                    id,
                    uuid: id.0,
                    name: name.to_string(),
                    metadata_path: String::new(),
                    data_path: String::new(),
                    temporary: name.is_empty(),
                }
            })
            .collect();
        TestCatalog {
            databases,
            tables: names.iter().map(|_| HashMap::new()).collect(),
            views: names.iter().map(|_| HashMap::new()).collect(),
            listings: RefCell::new(Vec::new()),
        }
    }

    fn slot(&self, db: DatabaseId) -> Option<usize> {
        self.databases.iter().position(|database| database.id == db)
    }

    fn add_table(&mut self, db: usize, name: &str, columns: &[(&str, &str)], parts: bool) {
        let storage = StorageBinding {
            engine: if parts { "ColumnStore" } else { "MemoryStore" }.into(),
            table_id: 100 + db as u128 * 100 + self.tables[db].len() as u128,
            own_files: parts,
            ..StorageBinding::default()
        };
        let def = TableDef {
            name: name.into(),
            columns: columns
                .iter()
                .map(|(name, ty)| {
                    coordinator_catalog::ColumnDef::new(*name, DataType::from_name(ty).unwrap())
                })
                .collect(),
            checks: Vec::new(),
            constraints: Default::default(),
            storage,
        };
        self.tables[db].insert(name.to_ascii_lowercase(), def);
    }

    fn add_view(&mut self, db: usize, name: &str, sql: &str) {
        self.views[db].insert(
            name.to_ascii_lowercase(),
            ViewDef {
                name: name.into(),
                sql: sql.into(),
                uuid: 1000 + db as u128,
            },
        );
    }
}

impl Catalog for TestCatalog {
    fn table(&self, name: &str) -> Result<Option<&TableDef>> {
        self.table_in(DatabaseId::DEFAULT, name)
    }
    fn table_in(&self, db: DatabaseId, name: &str) -> Result<Option<&TableDef>> {
        Ok(self
            .slot(db)
            .and_then(|slot| self.tables[slot].get(&name.to_ascii_lowercase())))
    }
    fn view(&self, name: &str) -> Result<Option<&ViewDef>> {
        self.view_in(DatabaseId::DEFAULT, name)
    }
    fn view_in(&self, db: DatabaseId, name: &str) -> Result<Option<&ViewDef>> {
        Ok(self
            .slot(db)
            .and_then(|slot| self.views[slot].get(&name.to_ascii_lowercase())))
    }
    fn tables(&self) -> Result<Vec<&TableDef>> {
        Ok(self
            .tables
            .iter()
            .flat_map(|tables| tables.values())
            .collect())
    }
    fn views(&self) -> Result<Vec<&ViewDef>> {
        Ok(self.views.iter().flat_map(|views| views.values()).collect())
    }
    fn tables_in(&self, db: DatabaseId) -> Result<Vec<&TableDef>> {
        let Some(slot) = self.slot(db) else {
            return Ok(Vec::new());
        };
        self.listings.borrow_mut().push(slot);
        Ok(self.tables[slot].values().collect())
    }
    fn views_in(&self, db: DatabaseId) -> Result<Vec<&ViewDef>> {
        Ok(self
            .slot(db)
            .map(|slot| self.views[slot].values().collect())
            .unwrap_or_default())
    }
    fn owner_db(&self, name: &str) -> Result<Option<DatabaseId>> {
        for db in [DatabaseId::TEMPORARY, DatabaseId::DEFAULT] {
            if self.table_in(db, name)?.is_some() || self.view_in(db, name)?.is_some() {
                return Ok(Some(db));
            }
        }
        Ok(None)
    }
    fn db_of_schema(&self, name: &str) -> Result<Option<DatabaseId>> {
        Ok(self
            .databases
            .iter()
            .find(|database| !database.temporary && database.name == name)
            .map(|database| database.id))
    }
    fn databases(&self) -> &[coordinator_types::DatabaseInfo] {
        &self.databases
    }
}

/**
 * A context over a [`TestCatalog`] whose tables kept in parts have two parts each, and
 * which records each storage question it is asked by table name.
 */
struct CountingContext<'c> {
    catalog: &'c TestCatalog,
    totals: RefCell<Vec<String>>,
    parts: RefCell<Vec<String>>,
    sizes: RefCell<Vec<String>>,
    connections: Vec<crate::SystemConnection>,
    async_inserts: Vec<crate::SystemAsyncInsert>,
    backups: Vec<crate::SystemBackup>,
    users: Vec<crate::SystemUser>,
    roles: Vec<crate::SystemRole>,
    role_grants: Vec<crate::SystemRoleGrant>,
    grants: Vec<crate::SystemGrant>,
    row_policies: Vec<crate::SystemRowPolicy>,
    settings_profiles: Vec<crate::SystemSettingsProfile>,
    quotas: Vec<crate::SystemQuota>,
    quota_usage: Vec<crate::SystemQuotaUsage>,
    disks: Vec<crate::SystemDisk>,
    errors: Vec<coordinator_types::SystemError>,
    nodes: Vec<crate::SystemNode>,
    processes: Vec<crate::SystemProcess>,
}

impl<'c> CountingContext<'c> {
    fn new(catalog: &'c TestCatalog) -> CountingContext<'c> {
        CountingContext {
            catalog,
            totals: RefCell::new(Vec::new()),
            parts: RefCell::new(Vec::new()),
            sizes: RefCell::new(Vec::new()),
            connections: vec![connection()],
            async_inserts: vec![crate::SystemAsyncInsert {
                bucket_id: 7,
                database: "default".into(),
                table: "events".into(),
                table_id: 0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10,
                metadata_revision: 3,
                status: "Completed".into(),
                entries: 4,
                rows: 42,
                bytes: 2048,
                first_update_ms: 1_700_000_000_123,
                last_update_ms: 1_700_000_000_456,
                flush_trigger: "busy_timeout".into(),
                flush_duration_ms: 12,
                error_code: 0,
                error_message: String::new(),
            }],
            backups: vec![crate::SystemBackup {
                id: "backup-001".into(),
                operation: "BACKUP".into(),
                status: "completed".into(),
                target_scope: "TABLE default.events".into(),
                destination: "File('/backups/b1')".into(),
                started_at_ms: 1_700_000_000_000,
                finished_at_ms: Some(1_700_000_001_500),
                files_total: 10,
                files_copied: 7,
                files_reused: 3,
                bytes_total: 4096,
                bytes_written: 3072,
                pinned_bytes: 0,
                progress_pct: 100.0,
                base_backup: Some("File('/backups/b0')".into()),
                error_code: 0,
                error_message: String::new(),
                user_name: "default".into(),
                is_cluster: false,
            }],
            users: vec![crate::SystemUser {
                user_name: "alice".into(),
                is_admin: false,
                is_enabled: true,
                valid_until_ms: Some(1_893_456_000_000),
                auth_type: "argon2id".into(),
            }],
            roles: vec![crate::SystemRole {
                role_name: "analyst".into(),
            }],
            role_grants: vec![crate::SystemRoleGrant {
                grantee_name: "alice".into(),
                grantee_kind: "user".into(),
                role_name: "analyst".into(),
                with_admin_option: false,
            }],
            grants: vec![crate::SystemGrant {
                grantee_name: "analyst".into(),
                grantee_kind: "role".into(),
                privilege: "SELECT".into(),
                object_kind: "TABLE".into(),
                database_name: "default".into(),
                object_name: "events".into(),
                with_grant_option: true,
            }],
            row_policies: vec![crate::SystemRowPolicy {
                name: "tenant_isolation".into(),
                database: "default".into(),
                table: "events".into(),
                mode: "PERMISSIVE".into(),
                command: "ALL".into(),
                using_expression: Some("tenant_id = 1".into()),
                with_check_expression: Some("tenant_id = 1".into()),
                apply_to_all: false,
                apply_to_list: vec!["analyst".into()],
                apply_to_except: Vec::new(),
            }],
            settings_profiles: vec![crate::SystemSettingsProfile {
                name: "limited".into(),
                settings: "max_read_rows = 10000 MAX 50000".into(),
                inherit: vec!["base".into()],
                apply_to_all: false,
                apply_to_list: vec!["alice".into()],
                apply_to_except: Vec::new(),
            }],
            quotas: vec![crate::SystemQuota {
                name: "hourly_limit".into(),
                key_type: "USER_NAME".into(),
                intervals: "FOR INTERVAL 1 HOUR MAX queries = 100".into(),
                apply_to_all: true,
                apply_to_list: Vec::new(),
                apply_to_except: vec!["admin".into()],
            }],
            quota_usage: vec![crate::SystemQuotaUsage {
                quota_name: "hourly_limit".into(),
                quota_key: "alice".into(),
                start_time_ms: 1_700_000_000_000,
                end_time_ms: 1_700_003_600_000,
                duration_seconds: 3_600,
                queries: 5,
                max_queries: Some(100),
                errors: 1,
                max_errors: None,
                result_rows: 42,
                max_result_rows: Some(10_000),
                read_rows: 100,
                max_read_rows: None,
                execution_time_ms: 250,
                max_execution_time_ms: Some(60_000),
            }],
            disks: vec![crate::SystemDisk {
                name: "default".into(),
                path: "/var/lib/coordinator/".into(),
                free_space: 200_000_000,
                total_space: 1_000_000_000,
                ..Default::default()
            }],
            errors: vec![coordinator_types::SystemError {
                code: coordinator_types::ErrorCode::UnknownTable,
                value: 2,
                last_error_time: 100,
                last_error_message: "Unknown table t".into(),
                last_error_trace: Vec::new().into(),
                remote: false,
                query_id: "query-1".into(),
            }],
            nodes: vec![crate::SystemNode {
                shard_id: "node-1".into(),
                node_id: "node-1".into(),
                role: "local".into(),
                address: String::new(),
                is_local: true,
                is_alive: true,
                is_readonly: false,
                weight: 1,
                max_disk_usage_percent: 80,
                free_bytes: 500_000,
                total_bytes: 1_000_000,
                used_percent: 50,
                server_version: "0.1.7".into(),
                consecutive_failures: 0,
                last_checked_at: Some(1_700_000_000),
                last_error: String::new(),
                epoch: 1,
                applied_lsn: 42,
                lag_ms: 0,
                replication_state: "primary".into(),
                metastore_role: "leader".into(),
                catalog_version: 3,
                protocol_version: 24,
                min_cluster_version: "0.49".into(),
                max_cluster_version: "0.50".into(),
                is_draining: false,
            }],
            processes: vec![crate::SystemProcess {
                query_id: "query-1".into(),
                profile_events: std::collections::BTreeMap::from([("Query".into(), 1)]),
                settings: std::collections::BTreeMap::from([("max_workers".into(), "4".into())]),
                ..crate::SystemProcess::default()
            }],
        }
    }
}

/** An active native connection with a value in every column. */
fn connection() -> crate::SystemConnection {
    crate::SystemConnection {
        connection_id: 0x0123_4567_89ab_cdef_0123_4567_89ab_cdef,
        protocol: "TCP".into(),
        client_address: 0xffff_7f00_0001,
        client_port: 51234,
        server_port: 24700,
        user: "default".into(),
        query_id: "89abcdef-0123-4567-89ab-cdef01234567".into(),
        client_name: "test-client".into(),
        client_version_major: 26,
        client_version_minor: 8,
        client_version_patch: 1,
        connected_time: 100,
        last_query_time: Some(200),
    }
}

impl<'c> SystemContext<'c> for CountingContext<'c> {
    fn catalog(&self) -> &'c dyn Catalog {
        self.catalog
    }
    fn connections(&self) -> Vec<crate::SystemConnection> {
        self.connections.clone()
    }
    fn async_inserts(&self) -> Vec<crate::SystemAsyncInsert> {
        self.async_inserts.clone()
    }
    fn backups(&self) -> Vec<crate::SystemBackup> {
        self.backups.clone()
    }
    fn users(&self) -> Vec<crate::SystemUser> {
        self.users.clone()
    }
    fn roles(&self) -> Vec<crate::SystemRole> {
        self.roles.clone()
    }
    fn role_grants(&self) -> Vec<crate::SystemRoleGrant> {
        self.role_grants.clone()
    }
    fn grants(&self) -> Vec<crate::SystemGrant> {
        self.grants.clone()
    }
    fn row_policies(&self) -> Vec<crate::SystemRowPolicy> {
        self.row_policies.clone()
    }
    fn settings_profiles(&self) -> Vec<crate::SystemSettingsProfile> {
        self.settings_profiles.clone()
    }
    fn quotas(&self) -> Vec<crate::SystemQuota> {
        self.quotas.clone()
    }
    fn quota_usage(&self) -> Vec<crate::SystemQuotaUsage> {
        self.quota_usage.clone()
    }
    fn nodes(&self) -> Vec<crate::SystemNode> {
        self.nodes.clone()
    }
    fn processes(&self) -> Vec<crate::SystemProcess> {
        self.processes.clone()
    }
    fn errors(&self, names: Option<&[Vec<u8>]>) -> Vec<coordinator_types::SystemError> {
        self.errors
            .clone()
            .into_iter()
            .filter(|error| {
                names.is_none_or(|names| {
                    names
                        .binary_search_by(|name| name.as_slice().cmp(error.code.name().as_bytes()))
                        .is_ok()
                })
            })
            .collect()
    }
    fn disks(&self) -> Result<Vec<crate::SystemDisk>> {
        Ok(self.disks.clone())
    }
    fn recorded_settings(&self, _db: DatabaseId, _table: &TableDef) -> Result<Vec<Setting>> {
        Ok(Vec::new())
    }
    fn totals(&self, _db: DatabaseId, table: &TableDef) -> Result<Totals> {
        self.totals.borrow_mut().push(table.name.clone());
        Ok(Totals {
            rows: Some(10),
            bytes: Some(100),
        })
    }
    fn mutations(&self, _db: DatabaseId, _table: &TableDef) -> Result<Vec<crate::SystemMutation>> {
        Ok(Vec::new())
    }
    fn parts(&self, _db: DatabaseId, table: &TableDef) -> Result<Option<Vec<SystemPart>>> {
        self.parts.borrow_mut().push(table.name.clone());
        if !table.storage.own_files {
            return Ok(None);
        }
        let part = |n: u64| SystemPart {
            name: format!("all_{n}_{n}_0"),
            partition_id: "all".to_string(),
            partition_value: "tuple()".to_string(),
            rows: 5,
            bytes_on_disk: 50,
            level: 0,
            min_block_number: n,
            max_block_number: n,
            marks: 2,
            modification_time: 1_700_000_000,
            has_lightweight_delete: n == 2,
            dir: format!("1/all_{n}_{n}_0"),
            path: String::new(),
            active: true,
            remove_time: 0,
            data_version: n,
            reference_count: 1,
            compression_codec: "LZ4".to_string(),
            disk_name: "default".to_string(),
            ttl: Default::default(),
        };
        Ok(Some(vec![part(1), part(2)]))
    }
    fn part_sizes(
        &self,
        _db: DatabaseId,
        table: &TableDef,
        _part: &str,
    ) -> Result<Option<PartSizes>> {
        self.sizes.borrow_mut().push(table.name.clone());
        Ok(Some(PartSizes {
            data_compressed_bytes: 7,
            marks_bytes: 3,
            primary_key_bytes: 1,
            files: 4,
            columns: vec![(0, 7, 11, 3)],
            ..Default::default()
        }))
    }
    fn view_columns(&self, _db: DatabaseId, _view: &ViewDef) -> Result<Vec<(String, DataType)>> {
        Ok(vec![("x".to_string(), DataType::UInt8)])
    }
}

/** The system table `name`. */
fn id(name: &str) -> SystemTableId {
    lookup(name).unwrap_or_else(|| panic!("no system table {name}"))
}

/** The position of column `column` of system table `table`. */
fn position(table: &str, column: &str) -> usize {
    id(table)
        .table()
        .columns()
        .iter()
        .position(|c| c.name == column)
        .unwrap()
}

/** Every row of a scan of `table` with `filter`, reading `projection`. */
fn scan<'c>(
    ctx: &CountingContext<'c>,
    table: &str,
    filter: &SystemFilter,
    projection: Option<&[usize]>,
) -> Vec<Row> {
    let mut scan = SystemScan::open(id(table), ctx, filter, projection).unwrap();
    let mut rows = Vec::new();
    while scan.next_rows(ctx, &mut rows).unwrap() {}
    rows
}

/** The text of a `String` cell. */
fn text(value: &Value) -> &str {
    std::str::from_utf8(value.as_bytes().expect("a String cell")).unwrap()
}

/** A filter restricting column `column` of `table` to `names`. */
fn filter(restrictions: &[(usize, &[&str])]) -> SystemFilter {
    let mut filter = SystemFilter::all();
    for (column, names) in restrictions {
        filter.restrict(*column, names.iter().map(|n| n.as_bytes().to_vec()));
    }
    filter
}

/** `main` with `n` tables `t0..` kept in parts, `aux` with one, and a temporary table. */
fn wide_catalog(n: usize) -> TestCatalog {
    let mut catalog = TestCatalog::new(&["default", "temp", "aux"]);
    for i in 0..n {
        catalog.add_table(
            0,
            &format!("t{i}"),
            &[("a", "UInt64"), ("b", "String")],
            true,
        );
    }
    catalog.add_table(2, "t1", &[("a", "UInt64")], true);
    catalog.add_table(1, "tmp", &[("q", "UInt32")], false);
    catalog.add_view(0, "v", "CREATE VIEW v AS SELECT 1 AS x");
    catalog
}

#[test]
fn schemas_parse_and_aliases_resolve() {
    let names: Vec<&str> = all().map(|t| t.table().name()).collect();
    assert_eq!(
        names,
        [
            "async_inserts",
            "backups",
            "client_connections",
            "column_catalog",
            "data_formats",
            "data_parts",
            "database_catalog",
            "distributed_transactions",
            "errors",
            "grants",
            "materialized_view_refreshes",
            "metastore",
            "nodes",
            "placement_policies",
            "procedures",
            "quota_usage",
            "quotas",
            "replication_status",
            "role_grants",
            "roles",
            "row_policies",
            "running_queries",
            "sequences",
            "settings_profiles",
            "source_functions",
            "sql_functions",
            "storage_cache",
            "storage_connections",
            "storage_targets",
            "table_catalog",
            "table_changes",
            "transactions",
            "triggers",
            "users",
        ]
    );
    let widths: Vec<usize> = all().map(|t| t.table().columns().len()).collect();
    assert_eq!(
        widths,
        [
            15, 19, 14, 26, 17, 70, 9, 9, 11, 7, 14, 17, 26, 3, 6, 15, 6, 14, 4, 1, 10, 48, 16, 6,
            3, 16, 14, 14, 15, 44, 18, 10, 11, 5
        ]
    );
    for t in all() {
        let table = t.table();
        let mut seen = std::collections::HashSet::new();
        let mut aliases_started = false;
        for column in table.columns() {
            assert!(
                seen.insert(column.name),
                "{}.{} is listed twice",
                table.name(),
                column.name
            );
            let ty = column.data_type();
            match column.alias_of {
                Some(target) => {
                    aliases_started = true;
                    let target = table
                        .columns()
                        .iter()
                        .find(|c| c.name == target)
                        .expect("alias target");
                    if column.alias_kind == crate::SystemAliasKind::Column {
                        assert_eq!(target.data_type(), ty, "{}.{}", table.name(), column.name);
                    }
                }
                None => assert!(
                    !aliases_started,
                    "{}.{} follows an ALIAS column",
                    table.name(),
                    column.name
                ),
            }
        }
        for &key in table.key_columns() {
            let column = &table.columns()[key];
            assert_eq!(
                column.data_type(),
                DataType::String,
                "key {}.{}",
                table.name(),
                column.name
            );
            assert!(column.alias_of.is_none());
        }
    }
    assert_eq!(lookup("TABLE_CATALOG"), None);
}

#[test]
fn a_named_table_is_the_only_one_asked_about() {
    let catalog = wide_catalog(10_000);
    let ctx = CountingContext::new(&catalog);
    let named = filter(&[
        (position("data_parts", "database_name"), &["default"]),
        (position("data_parts", "table_name"), &["t5000"]),
    ]);
    let rows = scan(&ctx, "data_parts", &named, None);
    assert_eq!(rows.len(), 2);
    let name = position("data_parts", "data_part_name");
    assert_eq!(
        rows.iter().map(|r| text(&r[name])).collect::<Vec<_>>(),
        ["all_1_1_0", "all_2_2_0"]
    );
    assert!(
        catalog.listings.borrow().is_empty(),
        "a name filter must not list every table"
    );
    assert_eq!(*ctx.parts.borrow(), ["t5000"]);
    assert_eq!(*ctx.sizes.borrow(), ["t5000", "t5000"]);

    let ctx = CountingContext::new(&catalog);
    let named = filter(&[
        (position("table_catalog", "database_name"), &["aux"]),
        (position("table_catalog", "object_name"), &["t1"]),
    ]);
    let rows = scan(&ctx, "table_catalog", &named, None);
    assert_eq!(rows.len(), 1);
    assert_eq!(*ctx.totals.borrow(), ["t1"]);
    assert_eq!(*ctx.parts.borrow(), ["t1"]);
}

#[test]
fn unread_columns_are_never_computed() {
    let catalog = wide_catalog(100);
    let ctx = CountingContext::new(&catalog);
    let name = position("data_parts", "data_part_name");
    let rows = scan(&ctx, "data_parts", &SystemFilter::all(), Some(&[name]));
    assert_eq!(rows.len(), 202);
    assert!(ctx.sizes.borrow().is_empty());
    assert!(rows.iter().all(|r| {
        r.iter()
            .enumerate()
            .all(|(i, v)| (i == name) != v.is_null())
    }));

    let ctx = CountingContext::new(&catalog);
    scan(
        &ctx,
        "column_catalog",
        &SystemFilter::all(),
        Some(&[position("column_catalog", "column_name")]),
    );
    assert!(ctx.parts.borrow().is_empty() && ctx.sizes.borrow().is_empty());

    let ctx = CountingContext::new(&catalog);
    scan(
        &ctx,
        "table_catalog",
        &SystemFilter::all(),
        Some(&[position("table_catalog", "object_name")]),
    );
    assert!(ctx.totals.borrow().is_empty() && ctx.parts.borrow().is_empty());
}

#[test]
fn filtered_and_projected_rows_match_the_full_rows() {
    let catalog = wide_catalog(30);
    for table in [
        "database_catalog",
        "storage_targets",
        "errors",
        "table_catalog",
        "column_catalog",
        "data_parts",
    ] {
        let ctx = CountingContext::new(&catalog);
        let full = scan(&ctx, table, &SystemFilter::all(), None);
        let keys = id(table).table().key_columns();
        for key in keys {
            for name in ["default", "aux", "", "system", "t3", "t1", "nope", "T3"] {
                let filtered = scan(&ctx, table, &filter(&[(*key, &[name])]), None);
                let expected: Vec<&Row> = full.iter().filter(|r| text(&r[*key]) == name).collect();
                assert_eq!(
                    filtered.iter().collect::<Vec<_>>(),
                    expected,
                    "{table} where column {key} = {name:?}"
                );
            }
        }
        let width = id(table).table().columns().len();
        for column in 0..width {
            let projected = scan(&ctx, table, &SystemFilter::all(), Some(&[column]));
            assert_eq!(projected.len(), full.len());
            for (p, f) in projected.iter().zip(&full) {
                assert_eq!(p[column], f[column], "{table} column {column}");
            }
        }
    }
}

#[test]
fn an_empty_name_set_lists_nothing() {
    let catalog = wide_catalog(3);
    let ctx = CountingContext::new(&catalog);
    let none = filter(&[(position("table_catalog", "object_name"), &[])]);
    assert!(scan(&ctx, "table_catalog", &none, None).is_empty());
}

#[test]
fn objects_come_by_database_then_name() {
    let catalog = wide_catalog(3);
    let ctx = CountingContext::new(&catalog);
    let rows = scan(&ctx, "table_catalog", &SystemFilter::all(), None);
    let (database, name, temporary) = (
        position("table_catalog", "database_name"),
        position("table_catalog", "object_name"),
        position("table_catalog", "is_session_scoped"),
    );
    let listed: Vec<(String, String)> = rows
        .iter()
        .map(|r| (text(&r[database]).to_string(), text(&r[name]).to_string()))
        .collect();
    let expected = [
        ("", "tmp"),
        ("aux", "t1"),
        ("default", "t0"),
        ("default", "t1"),
        ("default", "t2"),
        ("default", "v"),
        ("system", "async_inserts"),
        ("system", "backups"),
        ("system", "client_connections"),
        ("system", "column_catalog"),
        ("system", "data_formats"),
        ("system", "data_parts"),
        ("system", "database_catalog"),
        ("system", "distributed_transactions"),
        ("system", "errors"),
        ("system", "grants"),
        ("system", "materialized_view_refreshes"),
        ("system", "metastore"),
        ("system", "nodes"),
        ("system", "placement_policies"),
        ("system", "procedures"),
        ("system", "quota_usage"),
        ("system", "quotas"),
        ("system", "replication_status"),
        ("system", "role_grants"),
        ("system", "roles"),
        ("system", "row_policies"),
        ("system", "running_queries"),
        ("system", "sequences"),
        ("system", "settings_profiles"),
        ("system", "source_functions"),
        ("system", "sql_functions"),
        ("system", "storage_cache"),
        ("system", "storage_connections"),
        ("system", "storage_targets"),
        ("system", "table_catalog"),
        ("system", "table_changes"),
        ("system", "transactions"),
        ("system", "triggers"),
        ("system", "users"),
    ];
    assert_eq!(
        listed,
        expected.map(|(d, n)| (d.to_string(), n.to_string()))
    );
    assert_eq!(rows[0][temporary], Value::UInt64(1));
    assert_eq!(rows[1][temporary], Value::UInt64(0));

    let rows = scan(&ctx, "database_catalog", &SystemFilter::all(), Some(&[0]));
    let names: Vec<&str> = rows.iter().map(|r| text(&r[0])).collect();
    assert_eq!(names, ["aux", "default", "system"]);
}

#[test]
fn alias_columns_repeat_their_target() {
    let catalog = wide_catalog(1);
    let ctx = CountingContext::new(&catalog);
    let (table, name) = (
        position("table_catalog", "table_name"),
        position("table_catalog", "object_name"),
    );
    for row in scan(&ctx, "table_catalog", &SystemFilter::all(), Some(&[table])) {
        assert!(!row[table].is_null());
        assert_eq!(row[table], row[name]);
    }
    let (bytes, on_disk) = (
        position("data_parts", "part_size_bytes"),
        position("data_parts", "storage_bytes"),
    );
    for row in scan(&ctx, "data_parts", &SystemFilter::all(), Some(&[bytes])) {
        assert_eq!(row[bytes], Value::UInt64(50));
        assert_eq!(row[bytes], row[on_disk]);
    }
}

#[test]
fn processes_are_filtered_and_map_aliases_are_computed() {
    let catalog = wide_catalog(1);
    let ctx = CountingContext::new(&catalog);
    let query_id = position("running_queries", "query_id");
    let names = [
        position("running_queries", "counter_names"),
        position("running_queries", "counter_values"),
        position("running_queries", "setting_names"),
        position("running_queries", "setting_values"),
    ];
    let rows = scan(
        &ctx,
        "running_queries",
        &filter(&[(query_id, &["query-1"])]),
        Some(&[query_id, names[0], names[1], names[2], names[3]]),
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(text(&rows[0][query_id]), "query-1");
    assert_eq!(
        rows[0][names[0]],
        Value::Array(Box::new([Value::string("Query")]))
    );
    assert_eq!(
        rows[0][names[1]],
        Value::Array(Box::new([Value::UInt64(1)]))
    );
    assert_eq!(
        rows[0][names[2]],
        Value::Array(Box::new([Value::string("max_workers")]))
    );
    assert_eq!(
        rows[0][names[3]],
        Value::Array(Box::new([Value::string("4")]))
    );
    assert!(
        scan(
            &ctx,
            "running_queries",
            &filter(&[(query_id, &["missing"])]),
            None,
        )
        .is_empty()
    );
}

#[test]
fn a_temporary_table_shows_what_reference_shows() {
    let catalog = wide_catalog(1);
    let ctx = CountingContext::new(&catalog);
    let rows = scan(
        &ctx,
        "table_catalog",
        &filter(&[(position("table_catalog", "database_name"), &[""])]),
        None,
    );
    assert_eq!(rows.len(), 1);
    let cell = |column: &str| rows[0][position("table_catalog", column)].clone();
    assert_eq!(
        text(&cell("create_statement")),
        "CREATE TEMPORARY TABLE tmp (`q` UInt32) ENGINE = MemoryStore"
    );
    assert_eq!(cell("row_count"), Value::UInt64(10));
    assert_eq!(cell("part_count"), Value::Null);
    assert_eq!(cell("stores_data"), Value::UInt64(0));
    assert!(
        scan(
            &ctx,
            "data_parts",
            &filter(&[(position("data_parts", "database_name"), &[""])]),
            None
        )
        .is_empty()
    );
}

#[test]
fn columns_sum_part_sizes_and_describe_types() {
    let catalog = wide_catalog(1);
    let ctx = CountingContext::new(&catalog);
    let rows = scan(
        &ctx,
        "column_catalog",
        &filter(&[
            (position("column_catalog", "database_name"), &["default"]),
            (position("column_catalog", "table_name"), &["t0"]),
        ]),
        None,
    );
    let cell = |row: usize, column: &str| rows[row][position("column_catalog", column)].clone();
    assert_eq!(rows.len(), 2);
    assert_eq!(cell(0, "compressed_bytes"), Value::UInt64(14));
    assert_eq!(cell(0, "mark_file_bytes"), Value::UInt64(6));
    assert_eq!(cell(1, "compressed_bytes"), Value::UInt64(0));
    assert_eq!(cell(0, "precision_digits"), Value::UInt64(64));
    assert_eq!(cell(1, "precision_digits"), Value::Null);
    assert_eq!(text(&cell(0, "serialization_preference")), "Default");
    assert_eq!(cell(1, "ordinal"), Value::UInt64(2));

    let rows = scan(
        &ctx,
        "column_catalog",
        &filter(&[(
            position("column_catalog", "table_name"),
            &["database_catalog"],
        )]),
        None,
    );
    let last = rows.last().unwrap();
    assert_eq!(
        text(&last[position("column_catalog", "column_name")]),
        "database_name"
    );
    assert_eq!(
        text(&last[position("column_catalog", "default_clause_kind")]),
        "ALIAS"
    );
    assert_eq!(
        text(&last[position("column_catalog", "default_sql")]),
        "object_name"
    );
}

#[test]
fn function_catalog_is_computed_from_metadata_and_filtered_by_name() {
    let catalog = wide_catalog(0);
    let ctx = CountingContext::new(&catalog);
    let rows = scan(
        &ctx,
        "sql_functions",
        &filter(&[(position("sql_functions", "function_name"), &["abs"])]),
        None,
    );
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(
        text(&row[position("sql_functions", "function_name")]),
        "abs"
    );
    assert_eq!(
        row[position("sql_functions", "is_aggregate_or_window")],
        Value::UInt64(0)
    );
    assert_eq!(
        row[position("sql_functions", "name_is_case_insensitive")],
        Value::UInt64(1)
    );
    assert_eq!(
        row[position("sql_functions", "function_origin")],
        Value::Int64(0)
    );
    assert!(text(&row[position("sql_functions", "summary")]).contains("absolute value"));
    assert_eq!(
        row[position("sql_functions", "is_deterministic")],
        Value::UInt64(1)
    );
    assert_eq!(
        row[position("sql_functions", "accepts_lambda")],
        Value::UInt64(0)
    );

    let rows = scan(
        &ctx,
        "source_functions",
        &filter(&[(position("source_functions", "function_name"), &["numbers"])]),
        None,
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0][position("source_functions", "function_name")],
        Value::string("numbers")
    );
    assert!(!text(&rows[0][position("source_functions", "summary")]).is_empty());
    assert_eq!(
        rows[0][position("source_functions", "allowed_in_read_only_mode")],
        Value::UInt64(1)
    );
}

#[test]
fn format_catalog_is_shared_filtered_and_projected() {
    let catalog = wide_catalog(0);
    let ctx = CountingContext::new(&catalog);
    let all_rows = scan(&ctx, "data_formats", &SystemFilter::all(), None);
    assert_eq!(all_rows.len(), 23);
    let rows = scan(
        &ctx,
        "data_formats",
        &filter(&[(position("data_formats", "format_name"), &["csv"])]),
        None,
    );
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(text(&row[position("data_formats", "format_name")]), "csv");
    assert_eq!(
        row[position("data_formats", "supports_input")],
        Value::UInt64(1)
    );
    assert_eq!(
        row[position("data_formats", "supports_output")],
        Value::UInt64(1)
    );
    assert_eq!(
        row[position("data_formats", "infers_schema")],
        Value::UInt64(1)
    );
    assert_eq!(
        row[position("data_formats", "related_formats")],
        Value::Array(Box::new([
            Value::string("csv_with_column_names"),
            Value::string("csv_with_column_names_and_types"),
        ]))
    );

    let name = position("data_formats", "format_name");
    let projected = scan(&ctx, "data_formats", &SystemFilter::all(), Some(&[name]));
    assert_eq!(projected.len(), all_rows.len());
    for (projected, full) in projected.iter().zip(&all_rows) {
        assert_eq!(projected[name], full[name]);
        assert!(
            projected
                .iter()
                .enumerate()
                .all(|(column, value)| column == name || value.is_null())
        );
    }
}

#[test]
fn disks_expose_the_local_snapshot() {
    let catalog = wide_catalog(0);
    let mut ctx = CountingContext::new(&catalog);
    let full = scan(&ctx, "storage_targets", &SystemFilter::all(), None);
    assert_eq!(
        full,
        [vec![
            Value::string("default"),
            Value::string("/var/lib/coordinator/"),
            Value::Float64(0.2),
            Value::Float64(1.0),
            Value::Float64(0.2),
            Value::Float64(0.0),
            Value::string("Local"),
            Value::string("None"),
            Value::string("None"),
            Value::UInt64(0),
            Value::UInt64(0),
            Value::UInt64(0),
            Value::UInt64(0),
            Value::UInt64(0),
            Value::string(""),
        ]]
    );
    ctx.disks.clear();
    assert!(scan(&ctx, "storage_targets", &SystemFilter::all(), None).is_empty());
}

#[test]
fn connections_expose_their_snapshot_and_projection() {
    let catalog = wide_catalog(0);
    let mut ctx = CountingContext::new(&catalog);
    let full = scan(&ctx, "client_connections", &SystemFilter::all(), None);
    assert_eq!(
        full,
        [vec![
            Value::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef),
            Value::string("TCP"),
            Value::from_u128(0xffff_7f00_0001),
            Value::UInt64(51234),
            Value::UInt64(24700),
            Value::string("default"),
            Value::string("active"),
            Value::string("89abcdef-0123-4567-89ab-cdef01234567"),
            Value::string("test-client"),
            Value::UInt64(26),
            Value::UInt64(8),
            Value::UInt64(1),
            Value::UInt64(100),
            Value::UInt64(200),
        ]]
    );
    for column in 0..full[0].len() {
        let projected = scan(
            &ctx,
            "client_connections",
            &SystemFilter::all(),
            Some(&[column]),
        );
        assert_eq!(projected.len(), 1);
        assert_eq!(projected[0][column], full[0][column]);
        assert!(
            projected[0]
                .iter()
                .enumerate()
                .all(|(other, value)| other == column || value.is_null())
        );
    }

    ctx.connections[0].query_id.clear();
    ctx.connections[0].last_query_time = None;
    let idle = scan(&ctx, "client_connections", &SystemFilter::all(), None);
    assert_eq!(
        idle[0][position("client_connections", "connection_state")],
        Value::string("idle")
    );
    assert_eq!(
        idle[0][position("client_connections", "query_id")],
        Value::string("")
    );
    assert_eq!(
        idle[0][position("client_connections", "last_query_at")],
        Value::Null
    );
}

#[test]
fn errors_expose_their_snapshot_and_name_filter() {
    let catalog = wide_catalog(0);
    let ctx = CountingContext::new(&catalog);
    let full = scan(&ctx, "errors", &SystemFilter::all(), None);
    assert_eq!(
        full,
        [vec![
            Value::string("UNKNOWN_TABLE"),
            Value::Int64(1002),
            Value::UInt64(2),
            Value::UInt64(100),
            Value::string("Unknown table t"),
            Value::string(""),
            Value::Array(Box::new([])),
            Value::UInt64(0),
            Value::string("query-1"),
            Value::Array(Box::new([])),
            Value::Array(Box::new([])),
        ]]
    );
    let name = position("errors", "error_name");
    assert_eq!(
        scan(&ctx, "errors", &filter(&[(name, &["UNKNOWN_TABLE"])]), None),
        full
    );
    assert!(
        scan(
            &ctx,
            "errors",
            &filter(&[(name, &["UNKNOWN_COLUMN"])]),
            None
        )
        .is_empty()
    );
}

#[test]
fn nodes_expose_cluster_snapshot_columns() {
    let catalog = wide_catalog(0);
    let ctx = CountingContext::new(&catalog);
    let full = scan(&ctx, "nodes", &SystemFilter::all(), None);
    assert_eq!(
        full,
        [vec![
            Value::string("node-1"),
            Value::string("node-1"),
            Value::string("local"),
            Value::string(""),
            Value::UInt64(1),
            Value::UInt64(1),
            Value::UInt64(0),
            Value::UInt64(1),
            Value::UInt64(80),
            Value::UInt64(500_000),
            Value::UInt64(1_000_000),
            Value::UInt64(50),
            Value::string("0.1.7"),
            Value::UInt64(0),
            Value::UInt64(1_700_000_000),
            Value::string(""),
            Value::UInt64(1),
            Value::UInt64(42),
            Value::UInt64(0),
            Value::string("primary"),
            Value::string("leader"),
            Value::UInt64(3),
            Value::UInt64(24),
            Value::string("0.49"),
            Value::string("0.50"),
            Value::UInt64(0),
        ]]
    );
}

#[test]
fn async_inserts_expose_snapshot_columns() {
    let catalog = wide_catalog(0);
    let ctx = CountingContext::new(&catalog);
    let full = scan(&ctx, "async_inserts", &SystemFilter::all(), None);
    assert_eq!(
        full,
        [vec![
            Value::UInt64(7),
            Value::string("default"),
            Value::string("events"),
            Value::from_u128(0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10),
            Value::UInt64(3),
            Value::string("Completed"),
            Value::UInt64(4),
            Value::UInt64(42),
            Value::UInt64(2048),
            Value::Int64(1_700_000_000_123),
            Value::Int64(1_700_000_000_456),
            Value::string("busy_timeout"),
            Value::UInt64(12),
            Value::UInt64(0),
            Value::string(""),
        ]]
    );
}

#[test]
fn backups_expose_snapshot_columns_and_id_filter() {
    let catalog = wide_catalog(0);
    let ctx = CountingContext::new(&catalog);
    let full = scan(&ctx, "backups", &SystemFilter::all(), None);
    assert_eq!(
        full,
        [vec![
            Value::string("backup-001"),
            Value::string("BACKUP"),
            Value::string("completed"),
            Value::string("TABLE default.events"),
            Value::string("File('/backups/b1')"),
            Value::Int64(1_700_000_000_000),
            Value::Int64(1_700_000_001_500),
            Value::UInt64(10),
            Value::UInt64(7),
            Value::UInt64(3),
            Value::UInt64(4096),
            Value::UInt64(3072),
            Value::UInt64(0),
            Value::Float64(100.0),
            Value::string("File('/backups/b0')"),
            Value::UInt64(0),
            Value::string(""),
            Value::string("default"),
            Value::UInt64(0),
        ]]
    );

    let id_col = position("backups", "id");
    assert_eq!(
        scan(&ctx, "backups", &filter(&[(id_col, &["backup-001"])]), None),
        full
    );
    assert!(scan(&ctx, "backups", &filter(&[(id_col, &["missing"])]), None).is_empty());
}

#[test]
fn rbac_system_tables_expose_columns_and_key_filters() {
    let catalog = wide_catalog(0);
    let ctx = CountingContext::new(&catalog);

    let users = scan(&ctx, "users", &SystemFilter::all(), None);
    assert_eq!(
        users,
        [vec![
            Value::string("alice"),
            Value::UInt64(0),
            Value::UInt64(1),
            Value::Int64(1_893_456_000_000),
            Value::string("argon2id"),
        ]]
    );
    assert!(
        scan(
            &ctx,
            "users",
            &filter(&[(position("users", "user_name"), &["bob"])]),
            None
        )
        .is_empty()
    );

    let roles = scan(&ctx, "roles", &SystemFilter::all(), None);
    assert_eq!(roles, [vec![Value::string("analyst")]]);

    let role_grants = scan(&ctx, "role_grants", &SystemFilter::all(), None);
    assert_eq!(
        role_grants,
        [vec![
            Value::string("alice"),
            Value::string("user"),
            Value::string("analyst"),
            Value::UInt64(0),
        ]]
    );

    let grants = scan(&ctx, "grants", &SystemFilter::all(), None);
    assert_eq!(
        grants,
        [vec![
            Value::string("analyst"),
            Value::string("role"),
            Value::string("SELECT"),
            Value::string("TABLE"),
            Value::string("default"),
            Value::string("events"),
            Value::UInt64(1),
        ]]
    );
    assert_eq!(
        scan(
            &ctx,
            "grants",
            &filter(&[(position("grants", "database_name"), &["default"])]),
            None
        ),
        grants
    );
    assert!(
        scan(
            &ctx,
            "grants",
            &filter(&[(position("grants", "object_name"), &["other"])]),
            None
        )
        .is_empty()
    );

    let policies = scan(&ctx, "row_policies", &SystemFilter::all(), None);
    assert_eq!(
        policies,
        [vec![
            Value::string("tenant_isolation"),
            Value::string("default"),
            Value::string("events"),
            Value::string("PERMISSIVE"),
            Value::string("ALL"),
            Value::string("tenant_id = 1"),
            Value::string("tenant_id = 1"),
            Value::UInt64(0),
            Value::Array(Box::new([Value::string("analyst")])),
            Value::Array(Box::new([])),
        ]]
    );
    assert!(
        scan(
            &ctx,
            "row_policies",
            &filter(&[(position("row_policies", "table"), &["other"])]),
            None
        )
        .is_empty()
    );

    let profiles = scan(&ctx, "settings_profiles", &SystemFilter::all(), None);
    assert_eq!(
        profiles,
        [vec![
            Value::string("limited"),
            Value::string("max_read_rows = 10000 MAX 50000"),
            Value::Array(Box::new([Value::string("base")])),
            Value::UInt64(0),
            Value::Array(Box::new([Value::string("alice")])),
            Value::Array(Box::new([])),
        ]]
    );

    let quotas = scan(&ctx, "quotas", &SystemFilter::all(), None);
    assert_eq!(
        quotas,
        [vec![
            Value::string("hourly_limit"),
            Value::string("USER_NAME"),
            Value::string("FOR INTERVAL 1 HOUR MAX queries = 100"),
            Value::UInt64(1),
            Value::Array(Box::new([])),
            Value::Array(Box::new([Value::string("admin")])),
        ]]
    );

    let usage = scan(&ctx, "quota_usage", &SystemFilter::all(), None);
    assert_eq!(
        usage,
        [vec![
            Value::string("hourly_limit"),
            Value::string("alice"),
            Value::Int64(1_700_000_000_000),
            Value::Int64(1_700_003_600_000),
            Value::UInt64(3_600),
            Value::UInt64(5),
            Value::UInt64(100),
            Value::UInt64(1),
            Value::Null,
            Value::UInt64(42),
            Value::UInt64(10_000),
            Value::UInt64(100),
            Value::Null,
            Value::UInt64(250),
            Value::UInt64(60_000),
        ]]
    );
    assert!(
        scan(
            &ctx,
            "quota_usage",
            &filter(&[(position("quota_usage", "quota_key"), &["bob"])]),
            None
        )
        .is_empty()
    );
}
