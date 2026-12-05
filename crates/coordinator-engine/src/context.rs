/*! Immutable server-wide state shared by lightweight SQL sessions. */

use crate::engine::SqlEngine;
use coordinator_catalog::AtomicCatalog;
use coordinator_exec::QuerySettings;
use coordinator_files::FileStore;
use coordinator_plan::QueryPlanner;
use coordinator_storage::EngineRegistry;
use coordinator_system::ConnectionSource;
use coordinator_types::Result;
use std::path::PathBuf;
use std::sync::Arc;

/** Shared catalog, storage, planner, and defaults for sessions of one server. */
#[derive(Clone)]
pub struct ServerContext {
    pub(crate) shared: Arc<Shared>,
}

pub(crate) struct Shared {
    pub(crate) catalog: Arc<AtomicCatalog>,
    pub(crate) registry: Arc<EngineRegistry>,
    pub(crate) planner: QueryPlanner,
    pub(crate) files: Arc<dyn FileStore>,
    pub(crate) spill_root: Option<PathBuf>,
    pub(crate) settings: QuerySettings,
    pub(crate) connections: Option<Arc<dyn ConnectionSource>>,
}

impl ServerContext {
    pub(crate) fn of(engine: &SqlEngine) -> Self {
        Self {
            shared: Arc::new(Shared {
                catalog: Arc::clone(&engine.catalog),
                registry: Arc::clone(&engine.registry),
                planner: engine.planner.clone(),
                files: Arc::clone(engine.session.shared_files()),
                spill_root: engine.rt.temporary_root(),
                settings: engine.rt.query_settings().clone(),
                connections: engine.rt.connection_source_shared(),
            }),
        }
    }

    /** Create an isolated SQL session without reopening server-wide state. */
    pub fn connect(&self) -> Result<SqlEngine> {
        SqlEngine::from_context(self)
    }
}
