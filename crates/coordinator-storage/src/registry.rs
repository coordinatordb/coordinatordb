/*!
 * [`EngineRegistry`]: the table engines and index kinds a connection knows, by name,
 * and which engine a table gets when its `CREATE TABLE` names none. The registry is the
 * catalog's [`StorageBinder`]: it binds each table to its engine and checks what the
 * table's definition needs of it.
 */

use std::sync::Arc;

use coordinator_catalog::{
    BindPurpose, Capabilities, Capability, SkippingIndexKind, StorageBinder, StorageBinding,
    TableDef,
};
use coordinator_sql::{CreateIndex, StorageClause};
use coordinator_types::{Error, ErrorCode, Result};

use crate::engine::{IndexKind, StorageEngine};
use crate::sorting_key::resolve_sorting_key;

#[derive(Clone)]
pub struct EngineRegistry {
    /** The engines in registration order. */
    engines: Vec<Arc<dyn StorageEngine>>,
    /** The position of the default engine in `engines`. */
    default: usize,
    /** An optional default for session-local tables; otherwise use `default`. */
    temporary_default: Option<usize>,
    /** The index kinds `CREATE INDEX ... TYPE` names, in registration order. */
    index_kinds: Vec<Arc<dyn IndexKind>>,
}

impl Default for EngineRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl EngineRegistry {
    /** An empty registry; the first registered engine becomes the default. */
    pub fn new() -> EngineRegistry {
        EngineRegistry {
            engines: Vec::new(),
            default: 0,
            temporary_default: None,
            index_kinds: [
                "minmax",
                "set",
                "bloom_filter",
                "full_text",
                "vector_similarity",
            ]
            .map(|name| Arc::new(BlockIndexKind(name)) as Arc<dyn IndexKind>)
            .into_iter()
            .collect(),
        }
    }

    /**
     * Add an engine.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` when an engine of the same name is registered already: two engines
     * cannot answer to one `ENGINE = name`.
     */
    pub fn register(&mut self, engine: Arc<dyn StorageEngine>) -> Result<()> {
        if self.position(engine.name()).is_some() {
            return Err(Error::internal(format!(
                "table engine {} is registered twice",
                engine.name()
            )));
        }
        self.engines.push(engine);
        Ok(())
    }

    /**
     * Add an index kind, for `CREATE INDEX ... TYPE <name>`.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` when an index kind of the same name is registered already.
     */
    pub fn register_index_kind(&mut self, kind: Arc<dyn IndexKind>) -> Result<()> {
        if self.index_kinds.iter().any(|k| k.name() == kind.name()) {
            return Err(Error::internal(format!(
                "index type {} is registered twice",
                kind.name()
            )));
        }
        self.index_kinds.push(kind);
        Ok(())
    }

    /**
     * The index kind named `name`, case-sensitively.
     *
     * # Errors
     *
     * `UNKNOWN_INDEX_TYPE` `unknown index type: <name>` when none is registered.
     */
    pub fn index_kind(&self, name: &str) -> Result<&Arc<dyn IndexKind>> {
        self.index_kinds
            .iter()
            .find(|k| {
                k.name() == name
                    || (k.requires() == Capability::DataSkippingIndex
                        && k.name().eq_ignore_ascii_case(name))
            })
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownIndexType,
                    format!("unknown index type: {name}"),
                )
            })
    }

    /**
     * Make the engine `name` the one a `CREATE TABLE` without `ENGINE` gets.
     *
     * # Errors
     *
     * `UNKNOWN_STORAGE` when no engine of that name is registered.
     */
    pub fn set_default(&mut self, name: &str) -> Result<()> {
        self.default = self.position(name).ok_or_else(|| unknown(name))?;
        Ok(())
    }

    /** Select the default for temporary tables; `UNKNOWN_STORAGE` if it is unregistered. */
    pub fn set_temporary_default(&mut self, name: &str) -> Result<()> {
        self.temporary_default = Some(self.position(name).ok_or_else(|| unknown(name))?);
        Ok(())
    }

    /** The temporary-table default, falling back to the ordinary default. */
    pub fn temporary_default(&self) -> &Arc<dyn StorageEngine> {
        &self.engines[self.temporary_default.unwrap_or(self.default)]
    }

    /**
     * The engine named `name`, case-sensitively.
     *
     * # Errors
     *
     * `UNKNOWN_STORAGE` `unknown table engine: <name>` when none is registered.
     */
    pub fn engine(&self, name: &str) -> Result<&Arc<dyn StorageEngine>> {
        self.position(name)
            .map(|i| &self.engines[i])
            .ok_or_else(|| unknown(name))
    }

    /**
     * The registered engine named by a table's binding.
     *
     * # Errors
     *
     * `UNKNOWN_STORAGE` when the binding names an engine that is not registered.
     */
    pub fn engine_of(&self, binding: &StorageBinding) -> Result<&Arc<dyn StorageEngine>> {
        self.engine(&binding.engine)
    }

    /** The engine a table gets when its `CREATE TABLE` names none. */
    pub fn default_engine(&self) -> &Arc<dyn StorageEngine> {
        &self.engines[self.default]
    }

    /** Every registered engine, in registration order. */
    pub fn engines(&self) -> impl Iterator<Item = &Arc<dyn StorageEngine>> {
        self.engines.iter()
    }

    /**
     * Find the registered engine implementing the requested replication bootstrap mode.
     *
     * # Errors
     *
     * `UNSUPPORTED_FEATURE` when no registered engine supports `mode`.
     */
    pub fn engine_with_bootstrap_mode(
        &self,
        mode: crate::ReplicationBootstrapMode,
    ) -> Result<&Arc<dyn StorageEngine>> {
        self.engines
            .iter()
            .find(|engine| engine.replication_bootstrap_mode() == mode)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnsupportedFeature,
                    format!("no registered storage engine supports replication mode {mode:?}"),
                )
            })
    }

    /**
     * The binding a table of `engine` records: its name and what it can do, with no
     * table id and no storage clause.
     */
    pub fn binding(engine: &dyn StorageEngine) -> StorageBinding {
        StorageBinding {
            database_name: Arc::from("default"),
            engine: engine.name().to_string(),
            capabilities: engine.capabilities(),
            own_files: engine.own_files(),
            relational_constraints: engine.relational_constraints(),
            merges_rows: false,
            table_id: 0,
            metadata_revision: 0,
            clause: None,
            partition_key: None,
            sorting_key: None,
            sample_key: None,
            key_error: None,
            skipping_indexes: Vec::new(),
            projections: None,
        }
    }

    /**
     * The engine for `purpose`: the storage clause's engine or the default for a new
     * table, and the existing binding's engine for a loaded or altered table.
     *
     * # Errors
     *
     * `UNKNOWN_STORAGE` when the engine named is not registered.
     */
    fn engine_for(
        &self,
        clause: Option<&StorageClause>,
        purpose: BindPurpose<'_>,
    ) -> Result<&Arc<dyn StorageEngine>> {
        match purpose {
            BindPurpose::Create { .. } => match clause.and_then(|c| c.engine.as_ref()) {
                Some(spec) => self.engine(&spec.name),
                None => Ok(self.default_engine()),
            },
            BindPurpose::Load { engine }
            | BindPurpose::AlterColumns { engine, .. }
            | BindPurpose::ModifySettings { engine, .. } => self.engine(engine),
        }
    }

    fn position(&self, name: &str) -> Option<usize> {
        self.engines.iter().position(|e| e.name() == name)
    }
}

impl std::fmt::Debug for EngineRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EngineRegistry")
            .field(
                "engines",
                &self.engines.iter().map(|e| e.name()).collect::<Vec<_>>(),
            )
            .field("default", &self.engines[self.default].name())
            .field(
                "index_kinds",
                &self
                    .index_kinds
                    .iter()
                    .map(|k| k.name())
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl StorageBinder for EngineRegistry {
    fn table_dropping(
        &self,
        files: &Arc<dyn coordinator_files::FileStore>,
        table: &TableDef,
    ) -> Result<()> {
        self.engine_of(&table.storage)?
            .drop_table(&mut crate::WriteCtx::new(files), table)
    }
    fn table_created(
        &self,
        files: &Arc<dyn coordinator_files::FileStore>,
        table: &TableDef,
    ) -> Result<()> {
        self.engine_of(&table.storage)?
            .create_table(&mut crate::WriteCtx::new(files), table)
    }

    fn prepare_catalog_change(
        &self,
        files: &dyn coordinator_files::FileStore,
        catalog: &dyn coordinator_catalog::Catalog,
    ) -> Result<()> {
        for engine in &self.engines {
            engine.prepare_catalog_change(files, catalog)?;
        }
        Ok(())
    }
    fn table_gone(&self, files: &dyn coordinator_files::FileStore, uuid: u128, name: &str) {
        if let Ok(engine) = self.engine(name) {
            engine.table_gone(files, uuid);
        }
    }

    /**
     * Bind `table` to its engine: resolve the engine (`engine_for`), then, for a new or
     * altered table, check in turn the capabilities its definition needs (in
     * [`Capability::ALL`] order; for an altered one [`Capability::AlterColumns`] first),
     * that the engine stores every stored column's
     * type (a `VIRTUAL` generated column is not stored), for an engine with
     * [`Capability::SortingKey`] the sorting key ([`resolve_sorting_key`]), and, for a new
     * one, the engine's check of the storage clause ([`StorageEngine::validate`]). A table
     * whose settings `ALTER TABLE ... MODIFY SETTING` changed needs
     * [`Capability::AlterSettings`] and passes the engine's check of the change
     * ([`StorageEngine::validate_settings_change`]).
     *
     * A loaded table's key is resolved too, since the binding carries it; when it does
     * not resolve (the stored definition was changed outside the engine) the reason goes
     * to [`StorageBinding::key_error`] instead of failing the load, so the rest of the
     * database opens and the table can still be dropped.
     */
    fn bind(
        &self,
        table: &TableDef,
        clause: Option<&StorageClause>,
        purpose: BindPurpose<'_>,
    ) -> Result<StorageBinding> {
        let engine = self.engine_for(clause, purpose)?;
        if !engine
            .capabilities()
            .contains(Capability::DataSkippingIndex)
            && let Some(index) = table
                .skipping_indexes()
                .iter()
                .find(|index| matches!(index.kind, SkippingIndexKind::VectorSimilarity(_)))
        {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                format!(
                    "index {}: vector_similarity requires a table engine supporting data skipping indexes",
                    index.name
                ),
            ));
        }
        let mut binding = EngineRegistry::binding(&**engine);
        let needs = match purpose {
            BindPurpose::Create { needs } => needs,
            BindPurpose::AlterColumns {
                needs,
                settings_changed,
                ..
            } => {
                // The statement is an ALTER: an engine that alters no columns refuses it
                // as that, whatever else the new definition needs.
                binding.require(Capability::AlterColumns, &table.name)?;
                if settings_changed {
                    binding.require(Capability::AlterSettings, &table.name)?;
                }
                needs
            }
            BindPurpose::ModifySettings { .. } => {
                binding.require(Capability::AlterSettings, &table.name)?;
                Capabilities::EMPTY
            }
            BindPurpose::Load { .. } => Capabilities::EMPTY,
        };
        for cap in needs.iter() {
            binding.require(cap, &table.name)?;
        }
        if matches!(
            purpose,
            BindPurpose::Create { .. } | BindPurpose::AlterColumns { .. }
        ) {
            if (!table.constraints.uniques.is_empty() || !table.constraints.foreign_keys.is_empty())
                && !engine.relational_constraints()
            {
                return Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    format!(
                        "table engine {} does not support UNIQUE or FOREIGN KEY constraints",
                        engine.name()
                    ),
                ));
            }
            let stored = table.columns.iter().filter(|c| !c.is_virtual_generated());
            if let Some(column) = stored
                .into_iter()
                .find(|c| !engine.stores_type(&c.data_type))
            {
                return Err(Error::new(
                    ErrorCode::ColumnTypeNotSupportedByEngine,
                    format!(
                        "table engine {} does not support column type {}: {}.{}",
                        engine.name(),
                        column.data_type,
                        table.name,
                        column.name
                    ),
                ));
            }
        }
        if binding.capabilities.contains(Capability::SortingKey) {
            match resolve_sorting_key(table, clause) {
                Ok(key) => binding.sorting_key = Some(key),
                Err(e) if matches!(purpose, BindPurpose::Load { .. }) => {
                    binding.key_error = Some(e.message().to_string())
                }
                Err(e) => return Err(e),
            }
        }
        match purpose {
            BindPurpose::Create { .. } => engine.validate(table, clause)?,
            BindPurpose::AlterColumns {
                before_table,
                before_clause,
                settings_changed,
                ..
            } => {
                engine.validate_column_alter(before_table, table, before_clause, clause)?;
                if settings_changed {
                    engine.validate_settings_change(table, before_clause, clause)?;
                }
                engine.validate(table, clause)?;
            }
            BindPurpose::ModifySettings { before, .. } => {
                engine.validate_settings_change(table, before, clause)?;
            }
            BindPurpose::Load { .. } => {}
        }
        let mut canonical_clause = clause.cloned();
        if let Some(c) = &mut canonical_clause {
            engine.canonicalize_settings(c);
        }
        binding.merges_rows = engine.merges_rows(table, canonical_clause.as_ref());
        binding.projections = table.storage.projections.clone();
        binding.skipping_indexes = table.skipping_indexes().to_vec();
        binding.partition_key = table.storage.partition_key.clone();
        binding.sample_key = table.storage.sample_key.clone();
        if let (Some(sample), Some(sorting)) = (&mut binding.sample_key, &binding.sorting_key)
            && let coordinator_sql::Expr::Column {
                schema: None,
                table: None,
                name,
            } = &sample.expr
            && let Some(pos) = table
                .columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(name))
        {
            sample.primary_key_column = sorting
                .primary()
                .iter()
                .position(|&p| p == pos)
                .map(|pk_idx| (pos, pk_idx));
        }
        binding.clause = canonical_clause;
        Ok(binding)
    }

    fn bind_index(&self, table: &TableDef, index: &CreateIndex) -> Result<()> {
        let Some(kind) = &index.kind else {
            return Err(Error::new(
                ErrorCode::SyntaxError,
                "CREATE INDEX requires TYPE",
            ));
        };
        let kind = self.index_kind(&kind.name)?;
        table.require(kind.requires())?;
        kind.validate(table, index)
    }
}

/** The built-in block indexes use the same definition validation as inline table DDL. */
struct BlockIndexKind(&'static str);

impl IndexKind for BlockIndexKind {
    fn name(&self) -> &'static str {
        self.0
    }
    fn requires(&self) -> Capability {
        Capability::DataSkippingIndex
    }
    fn validate(&self, _: &TableDef, index: &CreateIndex) -> Result<()> {
        if index.where_clause.is_some() {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                "A data skipping index covers every row and cannot have a WHERE clause",
            ));
        }
        if index.columns.iter().any(|column| column.order.is_some()) {
            return Err(Error::new(
                ErrorCode::InvalidDefinition,
                "An index expression cannot specify a sort order",
            ));
        }
        let kind = index
            .kind
            .as_ref()
            .ok_or_else(|| Error::new(ErrorCode::SyntaxError, "CREATE INDEX requires TYPE"))?;
        coordinator_catalog::SkippingIndexKind::from_sql(kind)?;
        Ok(())
    }
}

/** The error for an engine name no engine answers to. */
fn unknown(name: &str) -> Error {
    Error::new(
        ErrorCode::UnknownStorage,
        format!("unknown table engine: {name}"),
    )
}
