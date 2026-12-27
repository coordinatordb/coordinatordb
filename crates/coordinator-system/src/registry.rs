/*!
 * The tables of the `system` database, found by name ([`lookup`]) and named in a plan by
 * a [`SystemTableId`].
 */

use crate::async_inserts::AsyncInserts;
use crate::backups::Backups;
use crate::columns::Columns;
use crate::connections::Connections;
use crate::databases::Databases;
use crate::disks::Disks;
use crate::distributed_transactions::DistributedTransactions;
use crate::errors::Errors;
use crate::formats::Formats;
use crate::functions::Functions;
use crate::grants::Grants;
use crate::metastore::Metastore;
use crate::mutations::Mutations;
use crate::mv_refreshes::MaterializedViewRefreshes;
use crate::nodes::Nodes;
use crate::parts::Parts;
use crate::procedures::Procedures;
use crate::processes::Processes;
use crate::quota_usage::QuotaUsage;
use crate::quotas::Quotas;
use crate::replication_status::ReplicationStatus;
use crate::role_grants::RoleGrants;
use crate::roles::Roles;
use crate::row_policies::RowPolicies;
use crate::sequences::Sequences;
use crate::settings_profiles::SettingsProfiles;
use crate::storage_cache::StorageCache;
use crate::storage_connections::StorageConnections;
use crate::storage_policies::StoragePolicies;
use crate::table::SystemTable;
use crate::table_functions::TableFunctions;
use crate::tables::Tables;
use crate::transactions::Transactions;
use crate::triggers::Triggers;
use crate::users::Users;

/** The name of the `system` database. Names in the engine are case-sensitive, so it matches only in lower case. */
pub const DATABASE: &str = "system";

/** Every system table, by name (bytes), the order `system.table_catalog` lists them in. */
static TABLES: [&dyn SystemTable; 34] = [
    &AsyncInserts,
    &Backups,
    &Connections,
    &Columns,
    &Formats,
    &Parts,
    &Databases,
    &DistributedTransactions,
    &Errors,
    &Grants,
    &MaterializedViewRefreshes,
    &Metastore,
    &Nodes,
    &StoragePolicies,
    &Procedures,
    &QuotaUsage,
    &Quotas,
    &ReplicationStatus,
    &RoleGrants,
    &Roles,
    &RowPolicies,
    &Processes,
    &Sequences,
    &SettingsProfiles,
    &TableFunctions,
    &Functions,
    &StorageCache,
    &StorageConnections,
    &Disks,
    &Tables,
    &Mutations,
    &Transactions,
    &Triggers,
    &Users,
];

/**
 * A table of the `system` database, as a plan names it: `Copy`, comparable, and stable
 * for the life of the process.
 *
 * # Examples
 *
 * ```
 * use coordinator_system::lookup;
 *
 * let id = lookup("data_parts").expect("system.data_parts");
 * assert_eq!(id.table().name(), "data_parts");
 * assert_eq!(lookup("DATA_PARTS"), None);
 * ```
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SystemTableId(u8);

impl SystemTableId {
    /** The table the id names. */
    pub fn table(self) -> &'static dyn SystemTable {
        TABLES[usize::from(self.0)]
    }
}

/**
 * The system table named `name`, matched exactly (the engine's names are
 * case-sensitive: `system.TABLE_CATALOG` names no table); `None` for any other name.
 */
pub fn lookup(name: &str) -> Option<SystemTableId> {
    TABLES
        .iter()
        .position(|t| t.name() == name)
        .map(|i| SystemTableId(i as u8))
}

/** Every system table, by name. */
pub fn all() -> impl Iterator<Item = SystemTableId> {
    (0..TABLES.len()).map(|i| SystemTableId(i as u8))
}
