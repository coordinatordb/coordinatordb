/*! Catalog objects exposed by system tables, filtered before any storage work. */

use std::path::Path;

use coordinator_catalog::{
    Catalog, MaterializedViewDef, TableDef, UserFunctionDef, ViewDef, is_inner_mv_table_name,
};
use coordinator_fileformat::format::FormatInfo;
use coordinator_functions::FunctionName;
use coordinator_sql::QualifiedName;
use coordinator_types::{
    DataType, DatabaseId, DatabaseInfo, Error, ErrorCategory, ErrorCode, Result, SystemError,
};

use crate::context::{
    SystemAsyncInsert, SystemBackup, SystemConnection, SystemContext, SystemDisk,
    SystemDistributedTransaction, SystemGrant, SystemMetastore, SystemMvRefresh, SystemNode,
    SystemProcedure, SystemQuota, SystemQuotaUsage, SystemReplicationStatus, SystemRole,
    SystemRoleGrant, SystemRowPolicy, SystemSequence, SystemSettingsProfile, SystemStorageCache,
    SystemStorageConnection, SystemTransaction, SystemTrigger, SystemUser,
};
use crate::filter::SystemFilter;
use crate::process_list::SystemProcess;
use crate::registry::{self, SystemTableId};

/** A database from the statement's catalog snapshot, including session-local tables. */
#[derive(Debug, Clone, Copy)]
pub struct Database<'c> {
    /** The database's identity, name and durable metadata location. */
    pub meta: &'c DatabaseInfo,
    /** The server's data directory; absent for an embedded in-memory connection. */
    root: Option<&'c Path>,
}

impl<'c> Database<'c> {
    /** The visible name; session-local objects have the empty database name. */
    pub fn name(&self) -> &'c str {
        &self.meta.name
    }

    /** The stable database identity used by its table plans. */
    pub fn db(&self) -> Option<DatabaseId> {
        Some(self.meta.id)
    }

    /** The database's data directory, if it is persistent. */
    pub fn data_path(&self) -> Option<String> {
        (!self.meta.data_path.is_empty()).then(|| self.meta.data_path.clone())
    }

    /** The absolute path of a table file or part relative to the global store. */
    pub fn tables_path(&self, relative: &str) -> Option<String> {
        self.root.map(|root| directory_text(&root.join(relative)))
    }

    /** The table's metadata filename, escaped by the catalog's own filename codec. */
    pub fn table_metadata_path(&self, name: &str) -> String {
        if self.is_temporary() {
            return String::new();
        }
        self.root.map_or_else(String::new, |root| {
            root.join("metadata")
                .join(coordinator_catalog::encode_filename(self.name()))
                .join(format!(
                    "{}.sql",
                    coordinator_catalog::encode_filename(name)
                ))
                .to_string_lossy()
                .into_owned()
        })
    }

    /** Whether the database represents the current session's temporary objects. */
    pub fn is_temporary(&self) -> bool {
        self.meta.temporary
    }
}

/** Session objects use an unnamed database, which is absent from system.database_catalog. */
fn temporary_database() -> &'static DatabaseInfo {
    static INFO: std::sync::OnceLock<DatabaseInfo> = std::sync::OnceLock::new();
    INFO.get_or_init(|| DatabaseInfo {
        id: DatabaseId::TEMPORARY,
        uuid: 0,
        name: String::new(),
        metadata_path: String::new(),
        data_path: String::new(),
        temporary: true,
    })
}

/** Render a directory with its trailing separator. */
fn directory_text(path: &Path) -> String {
    let mut text = path.to_string_lossy().into_owned();
    if !text.ends_with('/') {
        text.push('/');
    }
    text
}

/** One object whose projected cells a system table computes. */
#[derive(Debug, Clone)]
pub enum Object<'c> {
    Database(Database<'c>),
    SystemTable(SystemTableId),
    AsyncInsert(SystemAsyncInsert),
    Backup(SystemBackup),
    User(SystemUser),
    Role(SystemRole),
    RoleGrant(SystemRoleGrant),
    Grant(SystemGrant),
    RowPolicy(SystemRowPolicy),
    SettingsProfile(SystemSettingsProfile),
    Quota(SystemQuota),
    QuotaUsage(SystemQuotaUsage),
    Connection(SystemConnection),
    Node(SystemNode),
    Metastore(SystemMetastore),
    Replication(SystemReplicationStatus),
    Sequence(SystemSequence),
    Trigger(SystemTrigger),
    Procedure(SystemProcedure),
    Transaction(SystemTransaction),
    DistributedTransaction(SystemDistributedTransaction),
    MvRefresh(SystemMvRefresh),
    Disk(SystemDisk),
    StorageCache(SystemStorageCache),
    StorageConnection(SystemStorageConnection),
    Error(SystemError),
    Process(Box<SystemProcess>),
    Format(&'static FormatInfo),
    Function(&'static FunctionName),
    UserFunction(&'c UserFunctionDef),
    Table {
        database: Database<'c>,
        def: &'c TableDef,
    },
    View {
        database: Database<'c>,
        def: &'c ViewDef,
    },
    MaterializedView {
        database: Database<'c>,
        def: &'c MaterializedViewDef,
    },
}

/** Which object families a system table lists. */
#[derive(Debug, Clone, Copy)]
pub(crate) struct Include {
    pub temporary: bool,
    pub views: bool,
    pub system: bool,
}

/** List the allowed databases in byte order, without touching any table storage. */
pub(crate) fn databases<'c>(
    ctx: &dyn SystemContext<'c>,
    filter: &SystemFilter,
    database_col: usize,
    temporary: bool,
) -> Vec<Database<'c>> {
    let catalog = ctx.catalog();
    let mut out: Vec<_> = catalog
        .databases()
        .iter()
        .filter(|meta| {
            (temporary || !meta.temporary) && filter.allows(database_col, meta.name.as_bytes())
        })
        .map(|meta| Database {
            meta,
            root: catalog.data_path(),
        })
        .collect();
    if temporary && filter.allows(database_col, b"") && !out.iter().any(|db| db.is_temporary()) {
        out.push(Database {
            meta: temporary_database(),
            root: None,
        });
    }
    out.sort_by(|a, b| a.name().as_bytes().cmp(b.name().as_bytes()));
    out
}

/**
 * List only the requested objects. Exact name filters use catalog lookups, so a query
 * for one table never enumerates unrelated tables or reads their data.
 *
 * # Errors
 *
 * Propagates catalog lookup errors.
 */
pub(crate) fn objects<'c>(
    ctx: &dyn SystemContext<'c>,
    filter: &SystemFilter,
    database_col: usize,
    name_col: usize,
    include: Include,
) -> Result<Vec<Object<'c>>> {
    let catalog = ctx.catalog();
    let mut out = Vec::new();
    for database in databases(ctx, filter, database_col, include.temporary) {
        let start = out.len();
        let db = database.meta.id;
        if include.system && db == DatabaseId::SYSTEM {
            out.extend(
                registry::all()
                    .filter(|t| filter.allows(name_col, t.table().name().as_bytes()))
                    .map(Object::SystemTable),
            );
        }
        match filter.names(name_col) {
            Some(names) => {
                for name in names
                    .iter()
                    .filter_map(|name| std::str::from_utf8(name).ok())
                {
                    if db == DatabaseId::SYSTEM && registry::lookup(name).is_some() {
                        continue;
                    }
                    if let Some(def) = catalog
                        .table_in(db, name)?
                        .filter(|table| table.name == name && !is_inner_mv_table_name(&table.name))
                    {
                        out.push(Object::Table { database, def });
                    } else if include.views
                        && let Some(def) =
                            catalog.view_in(db, name)?.filter(|view| view.name == name)
                    {
                        out.push(Object::View { database, def });
                    } else if include.views
                        && let Some(def) = catalog
                            .materialized_view_in(db, name)?
                            .filter(|mv| mv.name == name)
                    {
                        out.push(Object::MaterializedView { database, def });
                    }
                }
            }
            None => {
                out.extend(
                    catalog
                        .tables_in(db)?
                        .into_iter()
                        .filter(|def| !is_inner_mv_table_name(&def.name))
                        .map(|def| Object::Table { database, def }),
                );
                if include.views {
                    out.extend(
                        catalog
                            .views_in(db)?
                            .into_iter()
                            .map(|def| Object::View { database, def }),
                    );
                    out.extend(
                        catalog
                            .materialized_views_in(db)?
                            .into_iter()
                            .map(|def| Object::MaterializedView { database, def }),
                    );
                }
            }
        }
        out[start..].sort_by(|a, b| object_name(a).as_bytes().cmp(object_name(b).as_bytes()));
    }
    Ok(out)
}

/** The object's visible name, borrowed from the catalog snapshot. */
pub(crate) fn object_name<'a, 'c: 'a>(object: &'a Object<'c>) -> &'a str {
    match object {
        Object::Database(database) => database.name(),
        Object::SystemTable(id) => id.table().name(),
        Object::AsyncInsert(_) => "async_inserts",
        Object::Backup(job) => &job.id,
        Object::User(user) => &user.user_name,
        Object::Role(role) => &role.role_name,
        Object::RoleGrant(grant) => &grant.grantee_name,
        Object::Grant(grant) => &grant.grantee_name,
        Object::RowPolicy(policy) => &policy.name,
        Object::SettingsProfile(profile) => &profile.name,
        Object::Quota(quota) => &quota.name,
        Object::QuotaUsage(usage) => &usage.quota_name,
        Object::Connection(_) => "client_connections",
        Object::Node(node) => &node.node_id,
        Object::Metastore(meta) => &meta.node_id,
        Object::Replication(rep) => &rep.peer_id,
        Object::Sequence(seq) => &seq.sequence_name,
        Object::Trigger(trig) => &trig.trigger_name,
        Object::Procedure(proc_row) => &proc_row.procedure_name,
        Object::Transaction(_) => "transactions",
        Object::DistributedTransaction(tx) => &tx.gtx_id,
        Object::MvRefresh(info) => &info.view,
        Object::Disk(disk) => &disk.name,
        Object::StorageCache(cache) => &cache.disk_name,
        Object::StorageConnection(conn) => &conn.connection_name,
        Object::Error(error) => error.code.name(),
        Object::Process(process) => &process.query_id,
        Object::Format(format) => format.name,
        Object::Function(function) => function.name,
        Object::UserFunction(function) => &function.name,
        Object::Table { def, .. } => &def.name,
        Object::View { def, .. } => &def.name,
        Object::MaterializedView { def, .. } => &def.name,
    }
}

/** Which database an unqualified introspection target can resolve in. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lookup {
    Any,
    Persistent,
    Temporary,
}

/** Resolve an explicit database name against this statement's snapshot. */
pub fn database_named<'c>(catalog: &'c dyn Catalog, name: &str) -> Result<Option<Database<'c>>> {
    Ok(catalog
        .db_of_schema(name)?
        .and_then(|db| database_of(catalog, db)))
}

/** Find the metadata of an already-resolved database identity. */
fn database_of(catalog: &dyn Catalog, db: DatabaseId) -> Option<Database<'_>> {
    if db == DatabaseId::TEMPORARY {
        return Some(Database {
            meta: temporary_database(),
            root: None,
        });
    }
    catalog
        .databases()
        .iter()
        .find(|meta| meta.id == db)
        .map(|meta| Database {
            meta,
            root: catalog.data_path(),
        })
}

/** Resolve the persistent database of a view's unqualified dependency. */
pub(crate) fn table_home(catalog: &dyn Catalog, name: &str) -> Result<Option<String>> {
    Ok(catalog
        .owner_db(name)?
        .filter(|db| *db != DatabaseId::TEMPORARY)
        .and_then(|db| database_of(catalog, db))
        .map(|database| database.name().to_string()))
}

/**
 * Read a view's output schema. SQL errors leave an invalid view visible without
 * columns; I/O, corruption and cancellation errors still fail the system-table read.
 */
pub(crate) fn view_columns_if_compiled(
    ctx: &dyn SystemContext<'_>,
    db: DatabaseId,
    def: &ViewDef,
) -> Result<Option<Vec<(String, DataType)>>> {
    match ctx.view_columns(db, def) {
        Ok(columns) => Ok(Some(columns)),
        Err(error) if error.category() == ErrorCategory::Sql => Ok(None),
        Err(error) => Err(error),
    }
}

/** Resolve a system table first, then an ordinary table or view in the same database. */
pub fn object_in<'c>(
    catalog: &'c dyn Catalog,
    database: Database<'c>,
    name: &str,
) -> Result<Option<Object<'c>>> {
    let db = database.meta.id;
    if db == DatabaseId::SYSTEM
        && let Some(id) = registry::lookup(name)
    {
        return Ok(Some(Object::SystemTable(id)));
    }
    if let Some(def) = catalog.table_in(db, name)? {
        return Ok(Some(Object::Table { database, def }));
    }
    if let Some(def) = catalog.view_in(db, name)? {
        return Ok(Some(Object::View { database, def }));
    }
    Ok(catalog
        .materialized_view_in(db, name)?
        .map(|def| Object::MaterializedView { database, def }))
}

/** Resolve an introspection target using temporary-first or current-database rules. */
pub fn find_object<'c>(
    catalog: &'c dyn Catalog,
    name: &QualifiedName,
    lookup: Lookup,
) -> Result<Option<Object<'c>>> {
    if lookup == Lookup::Temporary {
        if name.schema.is_some() {
            return Ok(None);
        }
        return match database_of(catalog, DatabaseId::TEMPORARY) {
            Some(database) => object_in(catalog, database, &name.name),
            None => Ok(None),
        };
    }
    if let Some(schema) = &name.schema {
        let database = database_named(catalog, schema)?.ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownDatabase,
                format!("Database {schema} does not exist"),
            )
        })?;
        return object_in(catalog, database, &name.name);
    }
    let db = if lookup == Lookup::Any {
        catalog
            .owner_db(&name.name)?
            .unwrap_or(catalog.current_database())
    } else {
        catalog.current_database()
    };
    match database_of(catalog, db) {
        Some(database) => object_in(catalog, database, &name.name),
        None => Ok(None),
    }
}
