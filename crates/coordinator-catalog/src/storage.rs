use std::fmt;
use std::ops::BitOr;

use coordinator_sql::{CreateIndex, CreateTable, StorageClause};
use coordinator_types::{Error, ErrorCode, Result};

use crate::TableDef;

/**
 * One thing a table engine may or may not do. An engine declares the set it supports
 * ([`Capabilities`]); a statement that needs a missing one is refused before it touches
 * any data.
 *
 * The set of column types an engine stores is a predicate over `DataType` rather
 * than a flag, so it is not listed here:
 * the engine registry checks it when a table is created or a column added.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Capability {
    TextIndex,
    DataSkippingIndex,
    Persistence,
    SortingKey,
    AlterColumns,
    AlterSettings,
    ParallelScan,
    Mutations,
    LightweightDelete,
    LightweightUpdate,
    Ttl,
    Projection,
    Partitioning,
    FinalRead,
}

impl Capability {
    /** Every capability, in declaration order. */
    pub const ALL: [Capability; 14] = [
        Capability::TextIndex,
        Capability::DataSkippingIndex,
        Capability::Persistence,
        Capability::SortingKey,
        Capability::AlterColumns,
        Capability::AlterSettings,
        Capability::ParallelScan,
        Capability::Mutations,
        Capability::LightweightDelete,
        Capability::LightweightUpdate,
        Capability::Ttl,
        Capability::Projection,
        Capability::Partitioning,
        Capability::FinalRead,
    ];

    /** The capability's bit in a [`Capabilities`] set. */
    const fn bit(self) -> u32 {
        1 << self as u8
    }

    /**
     * The code a statement that needs this capability fails with on a table whose engine
     * lacks it.
     *
     * # Returns
     *
     * The capability's `..._NOT_SUPPORTED_BY_ENGINE` code, `UNSUPPORTED_FEATURE` for what
     * The engine answers `NOT_IMPLEMENTED` to ([`Capability::AlterColumns`],
     * [`Capability::Mutations`]), or `None` for [`Capability::Persistence`] and
     * [`Capability::ParallelScan`], which no statement needs.
     *
     * # Examples
     *
     * ```
     * use coordinator_catalog::Capability;
     * use coordinator_types::ErrorCode;
     *
     * assert_eq!(
     *     Capability::LightweightDelete.refusal_code(),
     *     Some(ErrorCode::UpdateDeleteNotSupportedByEngine)
     * );
     * assert_eq!(Capability::Persistence.refusal_code(), None);
     * assert_eq!(Capability::ParallelScan.refusal_code(), None);
     * ```
     */
    pub const fn refusal_code(self) -> Option<ErrorCode> {
        Some(match self {
            Capability::TextIndex => ErrorCode::TextIndexNotSupportedByEngine,
            Capability::Persistence => return None,
            Capability::SortingKey => ErrorCode::SortingKeyNotSupportedByEngine,
            Capability::AlterColumns => ErrorCode::UnsupportedFeature,
            Capability::AlterSettings => ErrorCode::AlterSettingsNotSupportedByEngine,
            Capability::ParallelScan => return None,
            Capability::Mutations => ErrorCode::UnsupportedFeature,
            Capability::LightweightDelete | Capability::LightweightUpdate => {
                ErrorCode::UpdateDeleteNotSupportedByEngine
            }
            Capability::DataSkippingIndex
            | Capability::Ttl
            | Capability::Projection
            | Capability::FinalRead => ErrorCode::UnsupportedFeature,
            Capability::Partitioning => ErrorCode::PartitioningNotSupportedByEngine,
        })
    }

    /**
     * What the capability lets a statement do, as the refusal message words it
     * (`table engine TestLog does not support UPDATE and DELETE: t`).
     */
    pub const fn phrase(self) -> &'static str {
        match self {
            Capability::TextIndex => "text indexes",
            Capability::DataSkippingIndex => "data skipping indexes",
            Capability::Persistence => "persistence",
            Capability::SortingKey => "a sorting key",
            Capability::AlterColumns => "ALTER of columns",
            Capability::AlterSettings => "MODIFY SETTING",
            Capability::ParallelScan => "parallel scans",
            Capability::Mutations => "mutations",
            Capability::LightweightDelete => "DELETE FROM",
            Capability::LightweightUpdate => "UPDATE",
            Capability::Ttl => "TTL",
            Capability::Projection => "projections",
            Capability::Partitioning => "partitioning",
            Capability::FinalRead => "FINAL",
        }
    }
}

impl fmt::Display for Capability {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.phrase())
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Capabilities(u32);

impl Capabilities {
    /** No capability: an engine that only appends and reads rows within one process. */
    pub const EMPTY: Capabilities = Capabilities(0);

    /** Every capability. */
    pub const ALL: Capabilities = {
        let mut bits = 0;
        let mut i = 0;
        while i < Capability::ALL.len() {
            bits |= Capability::ALL[i].bit();
            i += 1;
        }
        Capabilities(bits)
    };

    /** Whether the set holds `cap`. */
    pub const fn contains(self, cap: Capability) -> bool {
        self.0 & cap.bit() != 0
    }

    /** The set with `cap` added. */
    #[must_use]
    pub const fn with(self, cap: Capability) -> Capabilities {
        Capabilities(self.0 | cap.bit())
    }

    /** The set with `cap` removed. */
    #[must_use]
    pub const fn without(self, cap: Capability) -> Capabilities {
        Capabilities(self.0 & !cap.bit())
    }

    /** The capabilities in the set, in [`Capability::ALL`] order. */
    pub fn iter(self) -> impl Iterator<Item = Capability> {
        Capability::ALL
            .into_iter()
            .filter(move |c| self.contains(*c))
    }
}

impl From<Capability> for Capabilities {
    fn from(cap: Capability) -> Capabilities {
        Capabilities(cap.bit())
    }
}

impl BitOr for Capabilities {
    type Output = Capabilities;

    fn bitor(self, rhs: Capabilities) -> Capabilities {
        Capabilities(self.0 | rhs.0)
    }
}

impl BitOr<Capability> for Capabilities {
    type Output = Capabilities;

    fn bitor(self, rhs: Capability) -> Capabilities {
        self.with(rhs)
    }
}

impl BitOr for Capability {
    type Output = Capabilities;

    fn bitor(self, rhs: Capability) -> Capabilities {
        Capabilities::from(self).with(rhs)
    }
}

impl fmt::Debug for Capabilities {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.iter()).finish()
    }
}

/** The UUID and storage contract of one table. */
#[derive(Debug, Clone, Default)]
pub struct StorageBinding {
    pub database_name: std::sync::Arc<str>,
    pub metadata_revision: u128,
    pub engine: String,
    pub capabilities: Capabilities,
    pub own_files: bool,
    /** Whether the engine enforces `UNIQUE` / `FOREIGN KEY` constraints and supports unique-key probing. */
    pub relational_constraints: bool,
    /** Whether the table's storage configuration performs merge-time row folding. */
    pub merges_rows: bool,
    pub table_id: u128,
    pub clause: Option<StorageClause>,
    /** Resolved `PARTITION BY` specification when declared on the table. */
    pub partition_key: Option<PartitionKey>,
    pub sorting_key: Option<SortingKey>,
    /** Resolved `SAMPLE BY` specification when declared on the table. */
    pub sample_key: Option<SampleKey>,
    pub key_error: Option<String>,
    pub skipping_indexes: Vec<crate::SkippingIndex>,
    /** Query snapshots share immutable projection definitions until a schema change. */
    pub projections: Option<std::sync::Arc<Vec<crate::ProjectionDef>>>,
}

/** Resolved `PARTITION BY` specification of a table. */
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionKey {
    /** Partition key item expressions as written (`PARTITION BY tuple()` => empty). */
    pub exprs: Vec<coordinator_sql::Expr>,
    /** Result data type of each expression in [`Self::exprs`]. */
    pub data_types: Vec<coordinator_types::DataType>,
    /** Sorted, deduplicated stored column positions referenced by [`Self::exprs`]. */
    pub columns: Vec<usize>,
}

/** Resolved `SAMPLE BY` specification of a table. */
#[derive(Debug, Clone, PartialEq)]
pub struct SampleKey {
    /** The original SQL expression from `SAMPLE BY expr`. */
    pub expr: coordinator_sql::Expr,
    /** Result unsigned integer data type (`UInt8`, `UInt16`, `UInt32`, or `UInt64`). */
    pub data_type: coordinator_types::DataType,
    /** Stored column positions referenced by `expr` (populates `system.column_catalog.used_in_sample_key`). */
    pub columns: Vec<usize>,
    /**
     * When `expr` is a single bare column that also belongs to `sorting_key.primary()`,
     * holds `(column_pos, primary_key_index)` so `SAMPLE` queries can prune granules via
     * primary-key ranges.
     */
    pub primary_key_column: Option<(usize, usize)>,
}

impl SampleKey {
    /** Bit width of the sampling key's unsigned domain (`8`, `16`, `32`, or `64`). */
    pub fn bit_width(&self) -> u8 {
        match self.data_type {
            coordinator_types::DataType::UInt8 => 8,
            coordinator_types::DataType::UInt16 => 16,
            coordinator_types::DataType::UInt32 => 32,
            coordinator_types::DataType::UInt64 => 64,
            _ => 64,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SortingKey {
    pub columns: Vec<usize>,
    pub primary_len: usize,
}
impl SortingKey {
    pub fn primary(&self) -> &[usize] {
        &self.columns[..self.primary_len]
    }
}
impl StorageBinding {
    pub fn require(&self, cap: Capability, table: &str) -> coordinator_types::Result<()> {
        if self.capabilities.contains(cap) {
            return Ok(());
        }
        Err(self.refusal(cap, table))
    }
    pub fn alter_refusal(&self, kind: &str) -> Error {
        Error::new(
            ErrorCode::UnsupportedFeature,
            format!(
                "Alter of type '{kind}' is not supported by storage {}.",
                self.engine
            ),
        )
    }
    pub fn lightweight_update_refusal(&self) -> Error {
        let reason = if self.capabilities.contains(Capability::SortingKey) {
            "Lightweight updates are supported only for tables with materialized _block_number column. \
             Run 'MODIFY SETTING enable_block_number_column = 1' command to enable it."
                .to_string()
        } else {
            format!(
                "Table with engine {} doesn't support lightweight updates.",
                self.engine
            )
        };
        Error::new(
            ErrorCode::UnsupportedFeature,
            format!("Lightweight updates are not supported. {reason}"),
        )
    }
    pub fn refusal(&self, cap: Capability, table: &str) -> Error {
        if cap == Capability::Mutations {
            return Error::new(
                ErrorCode::UnsupportedFeature,
                format!("Table engine {} doesn't support mutations.", self.engine),
            );
        }
        match cap.refusal_code() {
            Some(code) => Error::new(
                code,
                format!(
                    "table engine {} does not support {}: {table}",
                    self.engine,
                    cap.phrase()
                ),
            ),
            None => Error::internal(format!(
                "no statement requires {} of a table engine",
                cap.phrase()
            )),
        }
    }
}
/** Why a table definition is being bound to its engine. */
#[derive(Clone, Copy)]
pub enum BindPurpose<'a> {
    Create {
        needs: Capabilities,
    },
    Load {
        engine: &'a str,
    },
    AlterColumns {
        engine: &'a str,
        needs: Capabilities,
        before_table: &'a TableDef,
        before_clause: Option<&'a StorageClause>,
        settings_changed: bool,
    },
    ModifySettings {
        engine: &'a str,
        before: Option<&'a StorageClause>,
    },
}
/** Registered engines validate definitions through this contract. */
pub trait StorageBinder: Send + Sync {
    /** Initialize a fresh UUID before its metadata becomes visible to other sessions. */
    /** Validate or prepare a drop while its metadata is still visible. */
    fn table_dropping(
        &self,
        _files: &std::sync::Arc<dyn coordinator_files::FileStore>,
        _table: &TableDef,
    ) -> Result<()> {
        Ok(())
    }
    fn table_created(
        &self,
        _files: &std::sync::Arc<dyn coordinator_files::FileStore>,
        _table: &TableDef,
    ) -> Result<()> {
        Ok(())
    }

    fn prepare_catalog_change(
        &self,
        _files: &dyn coordinator_files::FileStore,
        _catalog: &dyn crate::Catalog,
    ) -> Result<()> {
        Ok(())
    }
    fn table_gone(&self, _files: &dyn coordinator_files::FileStore, _uuid: u128, _engine: &str) {}
    fn bind(
        &self,
        table: &TableDef,
        clause: Option<&StorageClause>,
        purpose: BindPurpose<'_>,
    ) -> Result<StorageBinding>;
    fn bind_index(&self, table: &TableDef, index: &CreateIndex) -> Result<()>;
}
pub fn required_capabilities(stmt: &CreateTable) -> Capabilities {
    let mut needs = Capabilities::EMPTY;
    if stmt
        .storage
        .as_ref()
        .is_some_and(|clause| clause.partition_by.is_some())
    {
        needs = needs | Capability::Partitioning;
    }
    if stmt.storage.as_ref().is_some_and(|clause| {
        clause.order_by.is_some() || clause.primary_key.is_some() || clause.sample_by.is_some()
    }) {
        needs = needs | Capability::SortingKey;
    }
    if let coordinator_sql::CreateTableBody::Columns { constraints, .. } = &stmt.body
        && constraints
            .iter()
            .any(|c| matches!(c.kind, coordinator_sql::TableConstraintKind::Index(_)))
    {
        needs = needs | Capability::DataSkippingIndex;
    }
    if let coordinator_sql::CreateTableBody::Columns { constraints, .. } = &stmt.body
        && constraints
            .iter()
            .any(|c| matches!(c.kind, coordinator_sql::TableConstraintKind::Projection(_)))
    {
        needs = needs | Capability::Projection;
    }
    let table_ttl = stmt
        .storage
        .as_ref()
        .is_some_and(|clause| !clause.ttl.is_empty());
    let column_ttl = match &stmt.body {
        coordinator_sql::CreateTableBody::Columns { columns, .. } => columns.iter().any(|column| {
            column.constraints.iter().any(|constraint| {
                matches!(
                    constraint.kind,
                    coordinator_sql::ColumnConstraintKind::Ttl(_)
                )
            })
        }),
        coordinator_sql::CreateTableBody::AsSelect(_) => false,
    };
    if table_ttl || column_ttl {
        needs = needs | Capability::Ttl;
    }
    needs
}
