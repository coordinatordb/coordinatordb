/*! First-opener repair of native table files after the catalog has recovered metadata. */
use coordinator_catalog::Catalog;
use coordinator_storage::StorageSession;
use coordinator_types::Result;
use std::sync::Arc;
pub(crate) fn recover(catalog: &dyn Catalog, session: &StorageSession) -> Result<()> {
    coordinator_files::TxCommitLog::of(session.files()).recover(session.files())?;
    let tables = catalog.tables()?;
    for engine in session.registry().engines() {
        let own = tables
            .iter()
            .copied()
            .filter(|table| {
                session
                    .registry()
                    .engine_of(&table.storage)
                    .is_ok_and(|bound| Arc::ptr_eq(bound, engine))
            })
            .collect::<Vec<_>>();
        engine.recover(session.read(), &own)?;
    }
    Ok(())
}
