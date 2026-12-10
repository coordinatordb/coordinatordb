/*! Immutable server-wide state shared by lightweight SQL sessions. */

use crate::engine::SqlEngine;
use crate::system_logs::SystemLogService;
use coordinator_catalog::AtomicCatalog;
use coordinator_exec::QuerySettings;
use coordinator_files::FileStore;
use coordinator_plan::QueryPlanner;
use coordinator_storage::EngineRegistry;
use coordinator_system::{ConnectionSource, NodeSource, SystemNode};
use coordinator_types::Result;
use std::path::PathBuf;
use std::sync::{Arc, PoisonError, RwLock, Weak};

/** Shared late-bound holder for the cluster [`NodeSource`] exposed by `system.nodes`. */
#[derive(Default)]
pub(crate) struct SharedNodeSource {
    inner: RwLock<Option<Weak<dyn NodeSource>>>,
}

impl SharedNodeSource {
    fn set(&self, source: Option<Weak<dyn NodeSource>>) {
        *self.inner.write().unwrap_or_else(PoisonError::into_inner) = source;
    }
}

impl NodeSource for SharedNodeSource {
    fn snapshot(&self) -> Vec<SystemNode> {
        let weak = self
            .inner
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        weak.and_then(|w| w.upgrade())
            .map_or_else(Vec::new, |source| source.snapshot())
    }
}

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
    pub(crate) nodes: Arc<SharedNodeSource>,
    pub(crate) system_logs: Option<Arc<SystemLogService>>,
    pub(crate) block_private_url_networks: bool,
}

impl Drop for Shared {
    fn drop(&mut self) {
        if let Some(logs) = self.system_logs.take() {
            logs.release_owner(&self.catalog, &self.files, &self.registry);
        }
    }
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
                nodes: Arc::new(SharedNodeSource::default()),
                system_logs: engine
                    .system_logs
                    .as_ref()
                    .map(SystemLogService::clone_owner),
                block_private_url_networks: engine.block_private_url_networks,
            }),
        }
    }

    /** Create an isolated SQL session without reopening server-wide state. */
    pub fn connect(&self) -> Result<SqlEngine> {
        SqlEngine::from_context(self)
    }

    /** Sample available and total bytes of the database directory's filesystem. */
    pub fn disk_space(&self) -> Result<Option<coordinator_files::DiskSpace>> {
        self.shared.files.space()
    }

    /** Register (or clear) the live cluster [`NodeSource`] exposed through `system.nodes`. */
    pub fn set_node_source(&self, source: Option<Weak<dyn NodeSource>>) {
        self.shared.nodes.set(source);
    }
}
