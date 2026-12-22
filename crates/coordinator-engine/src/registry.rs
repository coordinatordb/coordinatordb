/*!
 * The table engines a connection is opened with by default: the one place in the
 * statement path that names an engine crate. A new engine is one line in
 * [`builtin_registry`] (and its crate in this crate's manifest); nothing else in the
 * engine, the planner, or the executor changes.
 */

use std::sync::Arc;

use coordinator_storage::EngineRegistry;
use coordinator_storage_memory::MemoryEngine;
use coordinator_storage_mergecolumns::MergeColumnsEngine;
use coordinator_storage_vectorstore::VectorStoreEngine;

/**
 * The built-in engines: `MergeColumns` for sorted immutable parts, and `Memory`
 * for RAM-resident column blocks with a durable journal. New user tables
 * use `MergeColumns` when their definition omits `ENGINE`.
 *
 * A caller that needs more engines extends it and opens the database with
 * [`open_with`](crate::open_with) or [`open_in_memory_with`](crate::open_in_memory_with).
 *
 * # Panics
 *
 * Never: the built-in engines have distinct names.
 *
 * # Examples
 *
 * ```
 * let registry = coordinator_engine::builtin_registry();
 * assert_eq!(registry.default_engine().name(), "MergeColumns");
 * assert!(registry.engine("MergeColumns").is_ok());
 * assert!(registry.engine("Memory").is_ok());
 * ```
 */
pub fn builtin_registry() -> EngineRegistry {
    builtin_registry_with_config(crate::EngineConfig::default())
}

/** The built-in engines with the configured MergeColumns part-cache capacity. */
pub fn builtin_registry_with_config(config: crate::EngineConfig) -> EngineRegistry {
    let mut registry = EngineRegistry::new();
    registry
        .register(Arc::new(MergeColumnsEngine::with_cache_bytes(
            config.part_cache_bytes,
            config.uncompressed_cache_bytes,
        )))
        .expect("distinct engine names");
    registry
        .register(Arc::new(MemoryEngine::new()))
        .expect("the built-in engines have distinct names");
    registry
        .register(Arc::new(VectorStoreEngine::new()))
        .expect("the built-in engines have distinct names");
    registry
        .set_default("MergeColumns")
        .expect("the default engine is registered");
    registry
        .set_temporary_default("Memory")
        .expect("the temporary default engine is registered");
    registry
}

#[cfg(test)]
mod tests {
    #[test]
    fn engine_and_storage_cache_defaults_stay_in_sync() {
        assert_eq!(
            crate::EngineConfig::default().part_cache_bytes,
            coordinator_storage_mergecolumns::PART_CACHE_BYTES
        );
    }
}
