#![cfg_attr(not(test), deny(clippy::unwrap_used))]

mod context;
mod corr_key;
mod env;
mod executor;
mod hash_table;
mod keys;
mod memory;
mod ops;
mod pipeline;
pub mod profile;
mod row;
mod row_expr;
mod runner;
mod runtime;
mod settings;
mod spill;
mod statement;
mod worker;

pub use executor::{BlockCursor, BlockRowsCursor, Executor, RowBlocksCursor, RowCursor};
pub use memory::{BATCH_BYTES, MemoryTracker, Reservation, row_bytes};
pub use ops::insert::{execute_async_insert_blocks, materialize_insert_block};
pub use ops::system_scan::StorageSystem;
pub use profile::{ProfileNode, ProfileNodeId, QueryProfiler};
pub use row_expr::{PlannedFills, PlannedTtls, compile_data_commands};
pub use runner::StreamingExecutor;
pub use runtime::{QuotaLiveBudget, Runtime, RuntimeFilterRegistry};
pub use settings::{
    DEFAULT_ASYNC_INSERT_BUSY_TIMEOUT_MS, DEFAULT_ASYNC_INSERT_MAX_DATA_SIZE,
    DEFAULT_ASYNC_INSERT_STALE_TIMEOUT_MS, DEFAULT_DISTRIBUTED_SEARCH_OVERSAMPLE,
    DEFAULT_MERGE_MIN_ROWS_PER_TASK, DEFAULT_WAIT_FOR_ASYNC_INSERT_TIMEOUT,
    MAX_DISTRIBUTED_SEARCH_OVERSAMPLE, QuerySettings, VectorFilterStrategy,
    validate_profile_setting,
};
pub use spill::{SpillBytesSnapshot, spill_bytes_snapshot};

/** Pre-spawn the global query worker pool at server startup so cold queries pay zero thread-init latency. */
pub fn warm_worker_pool() {
    let _ = worker::WorkerPool::capacity();
}
