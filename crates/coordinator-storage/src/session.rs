/*! One connection's opened tables, statement participants, and reader pin. */
use crate::{EngineRegistry, EngineState, ReadCtx, StorageTable, WriteCtx};
use coordinator_catalog::{Catalog, TableDef};
use coordinator_files::FileStore;
use coordinator_snapshot::PinSlot;
use coordinator_types::{DatabaseId, Error, Result};
use elsa::FrozenVec;
use std::cell::RefCell;
use std::collections::{HashSet, VecDeque};
use std::rc::Rc;
use std::sync::Arc;

pub struct StorageSession {
    registry: Arc<EngineRegistry>,
    files: Arc<dyn FileStore>,
    state: EngineState,
    open: FrozenVec<Box<OpenTable>>,
    participants: RefCell<VecDeque<Rc<dyn StorageTable>>>,
    maintenance: RefCell<HashSet<u128>>,
    pin: PinSlot,
}
struct OpenTable {
    uuid: u128,
    database: DatabaseId,
    table: Rc<dyn StorageTable>,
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
        }
    }
    pub fn pin_snapshot(&self) {
        self.pin.pin();
    }
    pub fn unpin_snapshot(&self) {
        self.pin.unpin();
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
    pub fn table(
        &self,
        catalog: &dyn Catalog,
        database: DatabaseId,
        def: &TableDef,
    ) -> Result<&dyn StorageTable> {
        if let Some(open) = self
            .open
            .iter()
            .find(|open| open.database == database && open.uuid == def.storage.table_id)
        {
            return Ok(&*open.table);
        }
        let table = self.reopen(catalog, database, def)?;
        Ok(&*self
            .open
            .push_get(Box::new(OpenTable {
                uuid: def.storage.table_id,
                database,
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
        self.table(catalog, database, def)?;
        let table = self
            .open
            .iter()
            .find(|open| open.database == database && open.uuid == def.storage.table_id)
            .expect("opened above");
        self.join(&table.table);
        Ok(&*table.table)
    }
    pub fn join(&self, table: &Rc<dyn StorageTable>) {
        let mut participants = self.participants.borrow_mut();
        if !participants
            .iter()
            .any(|joined| joined.def().storage.table_id == table.def().storage.table_id)
        {
            participants.push_back(Rc::clone(table));
        }
    }
    pub fn has_participants(&self) -> bool {
        !self.participants.borrow().is_empty()
    }
    pub fn finish_statement(&self) -> Result<()> {
        let participants: Vec<_> = self.participants.borrow_mut().drain(..).collect();
        for table in &participants {
            if let Err(error) = table.prepare_statement(&mut self.write()) {
                for participant in &participants {
                    participant.rolled_back(self.read());
                    self.queue_maintenance(participant.def().storage.table_id);
                }
                return Err(error);
            }
        }
        for (position, table) in participants.iter().enumerate() {
            if let Err(error) = table.finish_statement(&mut self.write()) {
                for participant in &participants[position..] {
                    participant.rolled_back(self.read());
                    self.queue_maintenance(participant.def().storage.table_id);
                }
                return Err(error);
            }
            self.queue_maintenance(table.def().storage.table_id);
        }
        Ok(())
    }
    pub fn abort_statement(&self) {
        while let Some(table) = self.participants.borrow_mut().pop_front() {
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
        for table in self
            .participants
            .borrow()
            .iter()
            .filter(|table| table.def().storage.table_id == def.storage.table_id)
        {
            table.schema_changed(def, &indexes)?;
        }
        Ok(())
    }
    pub fn reopen(
        &self,
        catalog: &dyn Catalog,
        db: DatabaseId,
        def: &TableDef,
    ) -> Result<Rc<dyn StorageTable>> {
        if let Some(error) = &def.storage.key_error {
            return Err(Error::format(error.clone()));
        }
        let indexes = catalog.indexes_on_in(db, &def.name)?;
        self.registry
            .engine_of(&def.storage)?
            .open_table(&self.state, def, &indexes)
    }
    pub fn end_statement(&mut self) {
        self.open.as_mut().clear();
    }
}
