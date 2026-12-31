/*!
 * Arrow IPC and Parquet interoperability with typed CoordinatorDB schemas and values.
 *
 * The crate owns shared schema/array conversion, incremental IPC stream input/output,
 * seekable IPC file input/output, projected Parquet input, and bounded Parquet output.
 * It does not depend on table functions, the CLI, planner, executor, or system tables.
 */

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

mod batch;
pub mod ipc;
pub mod parquet;
pub mod schema;

pub use batch::ArrowBatch;
pub use ipc::{EofReader, FileReader, FileWriter, StreamReader, StreamWriter};
pub use parquet::{ParquetReader, ParquetWriter};
