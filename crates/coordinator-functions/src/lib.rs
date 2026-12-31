/*!
 * The built-in SQL function library: one registry that resolves a name and argument
 * count to a concrete scalar, aggregate, or table-function handle, plus the native
 * implementations themselves.
 *
 * Only the binder (in `coordinator-plan`) resolves names: it looks a name up once at
 * bind time and stores the resolved `Arc<dyn …>` handle in the IR, so per-row dispatch
 * is a vtable call and never a name lookup. Table functions bind their output schema
 * and a streaming source instead of a scalar or aggregate kernel.
 *
 * This crate owns two concerns kept in separate modules: name -> handle *resolution*
 * (`registry`, exported as [`FunctionRegistry`] and [`Arity`]) and the per-family
 * *implementations* (`scalar`, `agg`, `table`, `datetime`, `json`). Each family module
 * has a `register` function that [`FunctionRegistry::builtins`] calls, so adding a
 * family is a new module plus one line there; resolution code never changes. Every
 * function states its result schema over its arguments; shared scalar type rules live
 * in `signature`.
 *
 * This root is a thin re-export hub — the real code lives in the submodules.
 */

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

mod agg;
mod bitmap;
mod block;
mod builtin;
mod datetime;
mod documentation;
mod geo;
mod grouping;
mod json;
mod locale_key;
mod names;
pub mod object_storage;
mod registry;
mod scalar;
mod selection;
mod signature;
mod table;
mod table_documentation;

#[cfg(test)]
mod testing;
mod value_text;

pub use agg::combinator::aggregate_base;
pub use agg::state_check::StateCheck;
pub use agg::user_aggregate::{
    SqlUserAggregateFunction, SqlUserAggregateKernel, SqlUserAggregateSpec,
};
pub use grouping::GroupingLookup;
pub use locale_key::LocaleSortKey;
pub use object_storage::{
    InlineObjectSpec, ObjectMeta, ObjectStorageClient, ObjectStorageKind, ObjectStorageProvider,
    ObjectWriteSink, TableFunctionSink,
};
pub use registry::{Arity, FunctionRegistry, aggregate_modifiers};
pub use scalar::sequence::bind_sequence_u64;
pub use table::{
    BoundTableFunction, DefaultTableFunctionBindContext, NativeInputDecoder, StatementCheck,
    TableFunction, TableFunctionArgument, TableFunctionArgumentKind, TableFunctionBindContext,
    TableFunctionBindResources, TableFunctionColumn, TableFunctionContext, TableFunctionCursor,
    TableFunctionMorsels, TableFunctionSource, TableFunctionSourceSpec, UrlConfig,
    decode_input_row_binary, decode_input_rows, decode_raw_input_rows, list_objects_for_cluster,
};

pub use documentation::FunctionDocumentation;
pub use names::{FUNCTION_NAMES, FunctionKind, FunctionName, canonical_function_name};
