/*! One connection's opened tables, statement participants, and reader pin. */
use crate::{
    DistributedTableProvider, EngineRegistry, EngineState, ExchangeSource, PreparedEngineTx,
    ReadCtx, StorageTable, WriteCtx,
};
use coordinator_catalog::{Catalog, ColumnCommandsPlan, TableDef};
use coordinator_files::FileStore;
use coordinator_snapshot::PinSlot;
use coordinator_types::{DatabaseId, Error, Result};
use elsa::FrozenVec;
use std::cell::{Cell, RefCell};
use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

pub struct StorageSession {
    registry: Arc<EngineRegistry>,
    files: Arc<dyn FileStore>,
    state: EngineState,
    open: FrozenVec<Box<OpenTable>>,
    participants: RefCell<VecDeque<usize>>,
    maintenance: RefCell<HashSet<u128>>,
    pin: PinSlot,
    pinned: Cell<bool>,
    tx_active: Cell<bool>,
    distributed_provider: RefCell<Option<Arc<dyn DistributedTableProvider>>>,
    exchange_source: RefCell<Option<Arc<dyn ExchangeSource>>>,
}
struct OpenTable {
    uuid: u128,
    database: DatabaseId,
    distributed: bool,
    table: Box<dyn StorageTable>,
}
impl StorageSession {
    pub fn new(registry: Arc<EngineRegistry>, files: Arc<dyn FileStore>) -> Self {
        let pin = files.snapshots().slot();
        let state = EngineState::new(Arc::clone(&files));
        Self {
            registry,
            files,
            state,
            open: FrozenVec::new(),
            participants: RefCell::new(VecDeque::new()),
            maintenance: RefCell::new(HashSet::new()),
            pin,
            pinned: Cell::new(false),
            tx_active: Cell::new(false),
            distributed_provider: RefCell::new(None),
            exchange_source: RefCell::new(None),
        }
    }
    pub fn pin_snapshot(&self) {
        if !self.pinned.replace(true) {
            self.pin.pin();
        }
    }
    pub fn unpin_snapshot(&self) {
        if !self.tx_active.get() && self.pinned.replace(false) {
            self.pin.unpin();
        }
    }
    /** Whether this session currently owns an active explicit transaction. */
    pub fn in_transaction(&self) -> bool {
        self.tx_active.get()
    }
    /** Begin an explicit transaction across all registered engines, holding the snapshot pin. */
    pub fn begin_tx(&self, tx_id: u64, snapshot_lsn: u64) {
        self.pin_snapshot();
        self.tx_active.set(true);
        for engine in self.registry.engines() {
            engine.begin_tx(&self.state, tx_id, snapshot_lsn);
        }
    }
    /** Register a newly created table privately in its engine's transaction overlay. */
    pub fn tx_created_table(&self, table: &TableDef) -> Result<()> {
        let engine = self.registry.engine_of(&table.storage)?;
        engine.tx_created_table(&self.state, table)
    }
    /** Record a `DROP TABLE` privately in its engine's transaction overlay. */
    pub fn tx_dropped_table(&self, table_id: u128, engine_name: &str) {
        if let Ok(engine) = self.registry.engine(engine_name) {
            engine.tx_dropped_table(&self.state, table_id);
        }
    }
    /** Record a `CHANGE TABLE` schema/setting change privately in its engine's overlay. */
    pub fn tx_altered_table(&self, before: &TableDef, plan: &ColumnCommandsPlan) -> Result<()> {
        let engine = self.registry.engine_of(&before.storage)?;
        engine.tx_altered_table(&self.state, before, plan)
    }
    /** Capture a savepoint across every registered storage engine. */
    pub fn tx_savepoint(&self, name: &str) {
        for engine in self.registry.engines() {
            engine.tx_savepoint(&self.state, name);
        }
    }
    /** Rewind every registered storage engine to savepoint `name`. */
    pub fn tx_rollback_to(&mut self, name: &str) {
        self.abort_statement();
        self.open.as_mut().clear();
        for engine in self.registry.engines() {
            engine.tx_rollback_to(&self.state, name);
        }
    }
    /** Release savepoint `name` across every registered storage engine. */
    pub fn tx_release_savepoint(&self, name: &str) {
        for engine in self.registry.engines() {
            engine.tx_release_savepoint(&self.state, name);
        }
    }
    /** Distinct table UUIDs modified by storage engines in the active transaction. */
    pub fn tx_modified_tables(&self) -> HashSet<u128> {
        let mut tables = HashSet::new();
        for engine in self.registry.engines() {
            tables.extend(engine.tx_modified_tables(&self.state));
        }
        tables
    }
    /** Number of storage engines holding uncommitted changes in the active transaction. */
    pub fn tx_dirty_engine_count(&self) -> usize {
        self.registry
            .engines()
            .filter(|engine| engine.tx_has_changes(&self.state))
            .count()
    }
    /**
     * Phase 1 of transactional `COMMIT`: prepare every dirty storage engine in strict
     * ascending `tx_lock_order()` to guarantee global deadlock freedom.
     */
    pub fn prepare_tx_engines(
        &self,
        tx_id: u64,
        has_catalog_ddl: bool,
        sync: bool,
    ) -> Result<Vec<Box<dyn PreparedEngineTx>>> {
        self.prepare_tx_engines_with_timeout(tx_id, has_catalog_ddl, sync, None)
    }

    /**
     * Bounded-timeout variant of [`Self::prepare_tx_engines`] for distributed 2PC `PREPARE`.
     * Forces `multi_engine = true` whenever `force_durable_prepare` is set so every engine
     * persists a crash-safe prepared intent prior to voting commit.
     */
    pub fn prepare_tx_engines_with_timeout(
        &self,
        tx_id: u64,
        force_durable_prepare: bool,
        sync: bool,
        lock_timeout: Option<std::time::Duration>,
    ) -> Result<Vec<Box<dyn PreparedEngineTx>>> {
        let mut engines: Vec<_> = self
            .registry
            .engines()
            .filter(|engine| engine.tx_has_changes(&self.state))
            .cloned()
            .collect();
        engines.sort_by_key(|engine| engine.tx_lock_order());
        let multi_engine = force_durable_prepare || engines.len() > 1;
        let mut prepared = Vec::with_capacity(engines.len());
        for engine in engines {
            match engine.prepare_tx_with_timeout(
                &self.state,
                tx_id,
                multi_engine,
                sync,
                lock_timeout,
            ) {
                Ok(Some(handle)) => prepared.push(handle),
                Ok(None) => {}
                Err(error) => {
                    for handle in prepared.into_iter().rev() {
                        handle.abort(&*self.files);
                    }
                    return Err(error);
                }
            }
        }
        Ok(prepared)
    }
    /** Abort and clear transaction state across every registered engine and release the pin. */
    pub fn abort_tx(&mut self) {
        self.abort_statement();
        self.open.as_mut().clear();
        for engine in self.registry.engines() {
            engine.abort_tx(&self.state);
        }
        self.tx_active.set(false);
        self.unpin_snapshot();
    }
    /** Finish an explicit transaction after commit publication, releasing any leftover engine tx state and the snapshot pin. */
    pub fn end_tx(&mut self) {
        self.participants.borrow_mut().clear();
        self.open.as_mut().clear();
        for engine in self.registry.engines() {
            engine.abort_tx(&self.state);
        }
        self.tx_active.set(false);
        self.unpin_snapshot();
    }
    pub fn registry(&self) -> &Arc<EngineRegistry> {
        &self.registry
    }
    pub fn files(&self) -> &dyn FileStore {
        &*self.files
    }
    pub fn shared_files(&self) -> &Arc<dyn FileStore> {
        &self.files
    }
    pub fn state(&self) -> &EngineState {
        &self.state
    }
    pub fn read(&self) -> ReadCtx<'_> {
        ReadCtx::new(&self.files)
    }
    pub fn write(&self) -> WriteCtx<'_> {
        WriteCtx::new(&self.files)
    }
    /**
     * Install or clear the statement-scoped [`DistributedTableProvider`].
     *
     * Clears any cached open table handles so distributed and local-only statements never
     * reuse each other's wrapped or unwrapped handles.
     */
    pub fn set_distributed_provider(
        &mut self,
        provider: Option<Arc<dyn DistributedTableProvider>>,
    ) {
        *self.distributed_provider.borrow_mut() = provider;
        self.participants.borrow_mut().clear();
        self.open.as_mut().clear();
    }

    /**
     * Clear the active [`DistributedTableProvider`] through a shared reference (used when a
     * streaming `SELECT` finishes or drops while borrowing `StorageSession`). The next
     * statement's `end_statement` reclaims open table handles before any new read begins.
     */
    pub fn clear_distributed_provider(&self) {
        *self.distributed_provider.borrow_mut() = None;
    }

    /** Whether a distributed table provider is currently active on this session. */
    pub fn has_distributed_provider(&self) -> bool {
        self.distributed_provider.borrow().is_some()
    }

    /** Install or clear the statement-scoped [`ExchangeSource`] for distributed DAG stages. */
    pub fn set_exchange_source(&mut self, source: Option<Arc<dyn ExchangeSource>>) {
        *self.exchange_source.borrow_mut() = source;
    }

    /** Clear the active [`ExchangeSource`] through a shared reference when a stream finishes. */
    pub fn clear_exchange_source(&self) {
        *self.exchange_source.borrow_mut() = None;
    }

    /** Clone the active [`ExchangeSource`], if a distributed DAG stage is running. */
    pub fn exchange_source(&self) -> Option<Arc<dyn ExchangeSource>> {
        self.exchange_source.borrow().clone()
    }

    /**
     * Read local metadata-only row and byte totals for `def` without invoking any active
     * [`DistributedTableProvider`] or caching the handle in `self.open`.
     */
    pub fn local_table_stats(
        &self,
        catalog: &dyn Catalog,
        database: DatabaseId,
        def: &TableDef,
    ) -> Result<crate::TableStatsSnapshot> {
        let table = self.reopen(catalog, database, def)?;
        let ctx = self.read();
        let rows = table.total_rows(ctx)?.unwrap_or(0);
        let bytes = table.total_bytes(ctx)?.unwrap_or(0);
        Ok(crate::TableStatsSnapshot { rows, bytes })
    }

    /**
     * Read local [`TableStats`](crate::TableStats) (rows, total bytes, and optional per-column
     * statistics) for `def` without invoking any active [`DistributedTableProvider`] or caching
     * the handle in `self.open`.
     *
     * # Errors
     *
     * Propagates any error from opening the local table handle or reading its metadata.
     */
    pub fn local_table_full_stats(
        &self,
        catalog: &dyn Catalog,
        database: DatabaseId,
        def: &TableDef,
        request: &crate::StatsRequest,
    ) -> Result<crate::TableStats> {
        let table = self.reopen(catalog, database, def)?;
        table.statistics(self.read(), request)
    }

    /**
     * Read [`TableStats`](crate::TableStats) (rows, total bytes, and optional per-column
     * statistics) through the session's cached table handle for `def`.
     *
     * # Errors
     *
     * Propagates any error from opening the table handle or reading its metadata.
     */
    pub fn table_statistics(
        &self,
        catalog: &dyn Catalog,
        database: DatabaseId,
        def: &TableDef,
        request: &crate::StatsRequest,
    ) -> Result<crate::TableStats> {
        let table = self.table(catalog, database, def)?;
        table.statistics(self.read(), request)
    }

    pub fn table(
        &self,
        catalog: &dyn Catalog,
        database: DatabaseId,
        def: &TableDef,
    ) -> Result<&dyn StorageTable> {
        let provider = self.distributed_provider.borrow().clone();
        let db_name = if provider.is_some()
            && database != DatabaseId::TEMPORARY
            && database != DatabaseId::SYSTEM
        {
            catalog.database_name(database)
        } else {
            None
        };
        let want_distributed = provider.is_some() && db_name.is_some();
        if let Some(open) = self.open.iter().find(|open| {
            open.database == database
                && open.uuid == def.storage.table_id
                && open.distributed == want_distributed
        }) {
            return Ok(&*open.table);
        }
        let mut table = self.reopen(catalog, database, def)?;
        if let (Some(provider), Some(db_name)) = (provider, db_name) {
            // Owned MV inner tables (`.inner_id.<uuid>`) carry per-shard UUIDs when
            // created via cluster DDL broadcast; address remote shards by the logical
            // materialized view name so each shard resolves its own inner table.
            if coordinator_catalog::is_inner_mv_table_name(&def.name)
                && let Ok(mvs) = catalog.materialized_views_in(database)
                && let Some(owner) = mvs
                    .into_iter()
                    .find(|mv| mv.owns_inner_table && mv.target_table_uuid == def.storage.table_id)
            {
                let mut remote_def = def.clone();
                remote_def.name = owner.name.clone();
                table = provider.wrap_table(db_name, &remote_def, table)?;
            } else {
                table = provider.wrap_table(db_name, def, table)?;
            }
        }
        Ok(&*self
            .open
            .push_get(Box::new(OpenTable {
                uuid: def.storage.table_id,
                database,
                distributed: want_distributed,
                table,
            }))
            .table)
    }
    pub fn writable(
        &self,
        catalog: &dyn Catalog,
        database: DatabaseId,
        def: &TableDef,
    ) -> Result<&dyn StorageTable> {
        if let Some((idx, open)) = self.open.iter().enumerate().find(|(_, open)| {
            open.database == database && open.uuid == def.storage.table_id && !open.distributed
        }) {
            self.join_index(idx);
            return Ok(&*open.table);
        }
        // Writes always target the local table directly, never a distributed read wrapper.
        let table = self.reopen(catalog, database, def)?;
        let idx = self.open.len();
        let opened = self.open.push_get(Box::new(OpenTable {
            uuid: def.storage.table_id,
            database,
            distributed: false,
            table,
        }));
        self.join_index(idx);
        Ok(&*opened.table)
    }
    /** Register an independently opened table handle as a statement participant (deduped by table UUID). */
    pub fn join(&self, table: Box<dyn StorageTable>) {
        let table_id = table.def().storage.table_id;
        let idx = self.open.len();
        self.open.push(Box::new(OpenTable {
            uuid: table_id,
            database: DatabaseId::DEFAULT,
            distributed: false,
            table,
        }));
        self.join_index(idx);
    }
    fn join_index(&self, idx: usize) {
        let mut participants = self.participants.borrow_mut();
        let table_id = self.open[idx].uuid;
        if !participants
            .iter()
            .any(|&joined| self.open[joined].uuid == table_id)
        {
            participants.push_back(idx);
        }
    }
    pub fn has_participants(&self) -> bool {
        !self.participants.borrow().is_empty()
    }
    pub fn finish_statement(&self) -> Result<()> {
        let participants: Vec<usize> = self.participants.borrow_mut().drain(..).collect();
        if self.tx_active.get() {
            for &idx in &participants {
                if let Err(error) = self.open[idx].table.stage_statement(&mut self.write()) {
                    for &participant in &participants {
                        self.open[participant].table.rolled_back(self.read());
                    }
                    return Err(error);
                }
            }
            return Ok(());
        }
        for &idx in &participants {
            if let Err(error) = self.open[idx].table.prepare_statement(&mut self.write()) {
                for &participant in &participants {
                    let table = &self.open[participant].table;
                    table.rolled_back(self.read());
                    self.queue_maintenance(table.def().storage.table_id);
                }
                return Err(error);
            }
        }
        for (position, &idx) in participants.iter().enumerate() {
            let table = &self.open[idx].table;
            if let Err(error) = table.finish_statement(&mut self.write()) {
                for &participant in &participants[position..] {
                    let t = &self.open[participant].table;
                    t.rolled_back(self.read());
                    self.queue_maintenance(t.def().storage.table_id);
                }
                return Err(error);
            }
            self.queue_maintenance(table.def().storage.table_id);
        }
        Ok(())
    }
    pub fn abort_statement(&self) {
        while let Some(idx) = self.participants.borrow_mut().pop_front() {
            let table = &self.open[idx].table;
            table.rolled_back(self.read());
            self.queue_maintenance(table.def().storage.table_id);
        }
    }
    pub fn take_maintenance(&self) -> Vec<u128> {
        self.maintenance.borrow_mut().drain().collect()
    }
    pub fn queue_maintenance(&self, uuid: u128) {
        self.maintenance.borrow_mut().insert(uuid);
    }
    pub fn schema_changed(
        &self,
        catalog: &dyn Catalog,
        db: DatabaseId,
        def: &TableDef,
    ) -> Result<()> {
        let indexes = catalog.indexes_on_in(db, &def.name)?;
        let matching: Vec<usize> = self
            .participants
            .borrow()
            .iter()
            .copied()
            .filter(|&idx| self.open[idx].uuid == def.storage.table_id)
            .collect();
        for idx in matching {
            self.open[idx].table.schema_changed(def, &indexes)?;
        }
        Ok(())
    }
    pub fn reopen(
        &self,
        catalog: &dyn Catalog,
        db: DatabaseId,
        def: &TableDef,
    ) -> Result<Box<dyn StorageTable>> {
        if let Some(error) = &def.storage.key_error {
            return Err(Error::format(error.clone()));
        }
        let indexes = catalog.indexes_on_in(db, &def.name)?;
        self.registry
            .engine_of(&def.storage)?
            .open_table(&self.state, def, &indexes)
    }
    pub fn end_statement(&mut self) {
        self.participants.borrow_mut().clear();
        self.open.as_mut().clear();
        *self.exchange_source.borrow_mut() = None;
    }
}

const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<StorageSession>();
};
