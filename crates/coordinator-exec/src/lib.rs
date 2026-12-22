mod context;
mod corr_key;
mod env;
mod executor;
mod hash_table;
mod keys;
mod memory;
mod ops;
mod pipeline;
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
pub use ops::system_scan::StorageSystem;
pub use row_expr::{PlannedFills, PlannedTtls, compile_data_commands};
pub use runner::StreamingExecutor;
pub use runtime::{Runtime, RuntimeFilterRegistry};
pub use settings::{DEFAULT_MERGE_MIN_ROWS_PER_TASK, QuerySettings, VectorFilterStrategy};

/** Pre-spawn the global query worker pool at server startup so cold queries pay zero thread-init latency. */
pub fn warm_worker_pool() {
    let _ = worker::WorkerPool::capacity();
}
