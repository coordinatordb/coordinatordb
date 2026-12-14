/*! A statement's storage: one session reaches UUID tables in every database. */
use crate::{ExchangeSource, ReadCtx, StorageEngine, StorageSession, StorageTable, WriteCtx};
use coordinator_catalog::{Catalog, TableDef};
use coordinator_types::{DatabaseId, Result};
use std::sync::Arc;

#[derive(Clone, Copy)]
pub struct StorageView<'a> {
    pub session: &'a StorageSession,
}
impl<'a> StorageView<'a> {
    pub fn read(self, _db: DatabaseId) -> Result<ReadCtx<'a>> {
        Ok(self.session.read())
    }
    pub fn one(self, _db: DatabaseId) -> Result<Self> {
        Ok(self)
    }
    pub fn table(
        self,
        catalog: &dyn Catalog,
        db: DatabaseId,
        def: &TableDef,
    ) -> Result<&'a dyn StorageTable> {
        self.session.table(catalog, db, def)
    }
    pub fn engine(self, _db: DatabaseId, def: &TableDef) -> Result<&'a Arc<dyn StorageEngine>> {
        self.session.registry().engine_of(&def.storage)
    }
    /** Active distributed DAG [`ExchangeSource`], if executing a multi-stage fragment. */
    pub fn exchange_source(self) -> Option<Arc<dyn ExchangeSource>> {
        self.session.exchange_source()
    }
}
#[derive(Clone, Copy)]
pub struct StorageSet<'a> {
    pub session: &'a StorageSession,
}
impl<'a> StorageSet<'a> {
    pub fn into_view(self) -> StorageView<'a> {
        StorageView {
            session: self.session,
        }
    }
    pub fn view(&self) -> StorageView<'a> {
        StorageView {
            session: self.session,
        }
    }
    pub fn table(
        &self,
        catalog: &dyn Catalog,
        db: DatabaseId,
        def: &TableDef,
    ) -> Result<&'a dyn StorageTable> {
        self.session.table(catalog, db, def)
    }
    pub fn writable(
        &mut self,
        catalog: &dyn Catalog,
        db: DatabaseId,
        def: &TableDef,
    ) -> Result<&'a dyn StorageTable> {
        self.session.writable(catalog, db, def)
    }
    pub fn reborrow(&self) -> Self {
        *self
    }
    /**
     * Flush staged writes of all current participants into the active transaction's private
     * MVCC overlay so subsequent reads/writes inside the same statement (such as SQL triggers)
     * immediately observe prior writes. No-op outside an active transaction.
     */
    pub fn stage_substatement(&self) -> Result<()> {
        if self.session.in_transaction() {
            self.session.finish_statement()?;
        }
        Ok(())
    }
    pub fn target(&self, db: DatabaseId) -> Result<StorageTarget<'a>> {
        Ok(StorageTarget {
            session: self.session,
            db,
        })
    }
}
pub struct StorageTarget<'a> {
    pub session: &'a StorageSession,
    pub db: DatabaseId,
}
impl<'a> StorageTarget<'a> {
    pub fn write(&self) -> WriteCtx<'a> {
        self.session.write()
    }
    pub fn read(&self) -> ReadCtx<'a> {
        self.session.read()
    }
    pub fn view(&self) -> StorageView<'a> {
        StorageView {
            session: self.session,
        }
    }
    pub fn as_set(&self) -> StorageSet<'a> {
        StorageSet {
            session: self.session,
        }
    }
    pub fn table(&self, catalog: &dyn Catalog, def: &TableDef) -> Result<&'a dyn StorageTable> {
        self.session.table(catalog, self.db, def)
    }
    pub fn writable(&self, catalog: &dyn Catalog, def: &TableDef) -> Result<&'a dyn StorageTable> {
        self.session.writable(catalog, self.db, def)
    }
}
