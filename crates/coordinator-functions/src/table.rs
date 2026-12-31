/*!
 * Table-valued built-in functions: typed constant arguments in, a temporary streaming
 * relation out. Implementations live in family modules; the planner and executor only
 * carry the bound source and never branch on a function's name.
 */

mod archive;
mod arrow;
mod basic;
mod catalog;
mod expand;
mod file;
mod filesystem;
mod format;
mod glob;
mod input;
pub(crate) mod object_storage;
mod random;
mod random_structure;
mod range_reader;
mod series;
mod structure;
mod url;
mod xlsx;

pub use format::{decode_input_row_binary, decode_input_rows, decode_raw_input_rows};
pub use input::NativeInputDecoder;
pub use object_storage::list_objects_for_cluster;

use coordinator_expr::FnContext;
use coordinator_fileformat::format::InputFormat;
use coordinator_fileformat::input::{InputConfig, InputSchema};
use coordinator_fileformat::options::FormatOptions;
use coordinator_memory::{MemoryTracker, Reservation};
use coordinator_types::{DataType, Error, ErrorCode, Result, Row, Value};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::object_storage::{ObjectStorageProvider, TableFunctionSink};
use crate::registry::{Arity, FunctionRegistry};

/** Network bounds shared by every URL open in one statement. */
#[derive(Clone, Debug)]
pub struct UrlConfig {
    pub max_redirects: u32,
    pub diagnostic_bytes: usize,
    pub connect_timeout: Duration,
    pub read_timeout: Duration,
    pub tls: ureq::tls::TlsConfig,
    /**
     * When `true` (server default), rejects loopback, RFC1918, CGNAT, and ULA targets
     * in addition to link-local / cloud metadata addresses (which are always blocked).
     */
    pub block_private_networks: bool,
}

impl Default for UrlConfig {
    fn default() -> Self {
        Self {
            max_redirects: 10,
            diagnostic_bytes: 4096,
            connect_timeout: Duration::from_secs(30),
            read_timeout: Duration::from_secs(30),
            tls: ureq::tls::TlsConfig::default(),
            block_private_networks: false,
        }
    }
}

#[derive(Debug, Hash, PartialEq, Eq)]
struct InferenceKey {
    url: String,
    format: &'static str,
    config: InputConfig,
    options: FormatOptions,
}

#[derive(Debug)]
struct InferenceEntry {
    schema: InputSchema,
    inferred_format: Option<InputFormat>,
    _held: Reservation,
}

/** Schemas inferred by repeated binding probes of one statement, never a remote-content cache. */
#[derive(Debug, Default)]
pub struct InferenceCache {
    entries: Mutex<HashMap<InferenceKey, InferenceEntry>>,
}

impl InferenceCache {
    pub(crate) fn get(
        &self,
        url: &str,
        format: &'static str,
        config: InputConfig,
        options: &FormatOptions,
    ) -> Option<InputSchema> {
        self.get_with_format(url, format, config, options)
            .map(|(schema, _)| schema)
    }

    pub(crate) fn get_with_format(
        &self,
        url: &str,
        format: &'static str,
        config: InputConfig,
        options: &FormatOptions,
    ) -> Option<(InputSchema, Option<InputFormat>)> {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&InferenceKey {
                url: url.to_owned(),
                format,
                config,
                options: options.clone(),
            })
            .map(|entry| (entry.schema.clone(), entry.inferred_format))
    }

    pub(crate) fn insert(
        &self,
        url: &str,
        format: &'static str,
        config: InputConfig,
        options: &FormatOptions,
        schema: InputSchema,
        memory: &MemoryTracker,
    ) -> Result<()> {
        self.insert_with_format(url, format, config, options, schema, None, memory)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn insert_with_format(
        &self,
        url: &str,
        format: &'static str,
        config: InputConfig,
        options: &FormatOptions,
        schema: InputSchema,
        inferred_format: Option<InputFormat>,
        memory: &MemoryTracker,
    ) -> Result<()> {
        let bytes = (schema
            .iter()
            .map(|column| size_of_val(column) + column.name.capacity())
            .sum::<usize>()
            + options.retained_bytes()) as u64;
        let mut held = Reservation::new(memory);
        held.grow(bytes)?;
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                InferenceKey {
                    url: url.to_owned(),
                    format,
                    config,
                    options: options.clone(),
                },
                InferenceEntry {
                    schema,
                    inferred_format,
                    _held: held,
                },
            );
        Ok(())
    }
}

/** A thread-safe cancellation and deadline check shared with binding-time input probes. */
#[derive(Clone)]
pub struct StatementCheck(Arc<dyn Fn() -> Result<()> + Send + Sync>);

impl StatementCheck {
    pub fn new(check: impl Fn() -> Result<()> + Send + Sync + 'static) -> Self {
        Self(Arc::new(check))
    }

    pub fn check(&self) -> Result<()> {
        (self.0)()
    }
}

impl std::fmt::Debug for StatementCheck {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("StatementCheck(..)")
    }
}

/** Host-independent services and bounded configuration shared by one statement's source binding. */
#[derive(Debug, Default)]
pub struct TableFunctionBindResources {
    pub input: InputConfig,
    pub format_options: FormatOptions,
    pub spool_root: Option<std::path::PathBuf>,
    pub url: UrlConfig,
    pub cache: InferenceCache,
    pub memory: MemoryTracker,
    pub check: Option<StatementCheck>,
    pub object_storage: Option<Arc<dyn ObjectStorageProvider>>,
}

impl TableFunctionBindResources {
    /** Check cancellation before each potentially blocking binding-time read. */
    pub fn check_statement(&self) -> Result<()> {
        self.check.as_ref().map_or(Ok(()), StatementCheck::check)
    }
}

/** One output column of a table function. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableFunctionColumn {
    pub name: String,
    pub data_type: DataType,
    /** Whether `SELECT *` skips this ALIAS column while direct references still resolve it. */
    pub hidden: bool,
}

impl TableFunctionColumn {
    /** A column with its native name and static type. */
    pub fn new(name: impl Into<String>, data_type: DataType) -> Self {
        Self {
            name: name.into(),
            data_type,
            hidden: false,
        }
    }

    /** Mark this computed column as hidden from star expansion. */
    pub fn hidden(mut self) -> Self {
        self.hidden = true;
        self
    }
}

/** The non-scalar argument forms preserved by the SQL parser and FROM binder. */
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum TableFunctionArgumentKind {
    Expression,
    Query(coordinator_sql::Select),
    ExplainQuery {
        options: coordinator_sql::ExplainOptions,
        select: coordinator_sql::Select,
    },
    PermittedQuery {
        select: coordinator_sql::Select,
        fallback: coordinator_sql::TableFunctionArg,
    },
    Source {
        name: coordinator_sql::QualifiedName,
        args: Vec<coordinator_sql::TableFunctionArg>,
    },
    Identifier(coordinator_sql::QualifiedName),
    Settings(Vec<coordinator_sql::Setting>),
}

/** A table-function argument after optional ordinary type checking and constant folding. */
#[derive(Debug, Clone)]
pub struct TableFunctionArgument {
    pub data_type: DataType,
    pub constant: bool,
    pub value: Option<Value>,
    pub kind: TableFunctionArgumentKind,
}

impl TableFunctionArgument {
    pub fn expression(&self) -> Option<(&DataType, bool, Option<&Value>)> {
        matches!(self.kind, TableFunctionArgumentKind::Expression).then_some((
            &self.data_type,
            self.constant,
            self.value.as_ref(),
        ))
    }
}

/** A source that needs the planner's query/catalog services rather than only a native cursor. */
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum TableFunctionSourceSpec {
    Stream(std::sync::Arc<dyn TableFunctionSource>),
    Query {
        select: coordinator_sql::Select,
        explain: Option<coordinator_sql::ExplainOptions>,
        fallback: Option<coordinator_sql::TableFunctionArg>,
    },
    Table {
        name: coordinator_sql::QualifiedName,
        repeat: bool,
    },
    Nested {
        name: coordinator_sql::QualifiedName,
        args: Vec<coordinator_sql::TableFunctionArg>,
        repeat: bool,
    },
    Merge {
        database: Option<String>,
        pattern: String,
    },
    Dictionary {
        name: coordinator_sql::QualifiedName,
    },
    Input,
}

/** The schema and source description of one bound table-function call. */
#[derive(Debug, Clone)]
pub struct BoundTableFunction {
    pub columns: Vec<TableFunctionColumn>,
    pub source: TableFunctionSourceSpec,
}

impl BoundTableFunction {
    pub fn stream(
        columns: Vec<TableFunctionColumn>,
        source: std::sync::Arc<dyn TableFunctionSource>,
    ) -> Self {
        Self {
            columns,
            source: TableFunctionSourceSpec::Stream(source),
        }
    }

    /** The native cursor of a source the planner has established needs no query/catalog adapter. */
    pub fn native_source(&self) -> Result<&std::sync::Arc<dyn TableFunctionSource>> {
        match &self.source {
            TableFunctionSourceSpec::Stream(source) => Ok(source),
            _ => Err(Error::internal(
                "a planned table source reached native execution",
            )),
        }
    }
}

/** Narrow host services available while binding a local table source. */
pub trait TableFunctionBindContext {
    /** Stable seed for unseeded schema inference within one statement's planning passes. */
    fn schema_seed(&self) -> u64 {
        0
    }

    /** Root that local file paths must stay within; `None` disables local file sources. */
    fn user_files_root(&self) -> Option<std::path::PathBuf> {
        None
    }

    /** Root holding `.playground/<user>/` uploads (in OS temp dir); falls back to `user_files_root`. */
    fn playground_files_root(&self) -> Option<std::path::PathBuf> {
        None
    }

    /** The authenticated user's private namespace below `user_files/.playground`. */
    fn playground_files_namespace(&self) -> Option<String> {
        None
    }

    /** Whether binding occurs in the source of an INSERT statement. */
    fn insert_source(&self) -> bool {
        false
    }

    /** Bounded input configuration, statement-local inference cache, and query memory. */
    fn resources(&self) -> Arc<TableFunctionBindResources> {
        Arc::new(TableFunctionBindResources::default())
    }

    /**
     * Enforce authorization before accessing an external source (`url`, `file`, `filesystem`).
     *
     * # Errors
     *
     * `ACCESS_DENIED` when the authenticated user is not allowed to read external sources.
     */
    fn check_external_source(&self, _kind: &str) -> Result<()> {
        Ok(())
    }
}

/** Whether a normalized relative path enters the private Playground namespace. */
pub(crate) fn is_playground_path(requested: &str) -> bool {
    Path::new(requested)
        .components()
        .find(|component| !matches!(component, std::path::Component::CurDir))
        .is_some_and(|component| component.as_os_str() == ".playground")
}

/** Reject private Playground paths outside the authenticated user's namespace. */
pub(crate) fn check_playground_path(
    host: &dyn TableFunctionBindContext,
    requested: &str,
) -> Result<()> {
    let allowed = host.playground_files_namespace();
    check_playground_path_for_namespace(allowed.as_deref(), requested)
}

/** Reject private Playground paths outside `allowed` namespace (works on canonicalized paths too). */
pub(crate) fn check_playground_path_for_namespace(
    allowed: Option<&str>,
    requested: &str,
) -> Result<()> {
    if !is_playground_path(requested) {
        return Ok(());
    }
    if Path::new(requested)
        .components()
        .any(|component| matches!(component, std::path::Component::ParentDir))
    {
        return Err(Error::new(
            ErrorCode::AccessDenied,
            "Access to another user's Playground files is denied",
        ));
    }
    let mut components = Path::new(requested)
        .components()
        .filter(|component| !matches!(component, std::path::Component::CurDir));
    components.next();
    let namespace = components.next();
    if namespace
        .zip(allowed)
        .is_some_and(|(namespace, allowed)| namespace.as_os_str() == allowed)
    {
        return Ok(());
    }
    Err(Error::new(
        ErrorCode::AccessDenied,
        "Access to another user's Playground files is denied",
    ))
}

/** Host-independent binding used by unit tests and embedded generated sources. */
#[derive(Debug, Default)]
pub struct DefaultTableFunctionBindContext;

impl TableFunctionBindContext for DefaultTableFunctionBindContext {}

/** A table function registered by name and argument count. */
pub trait TableFunction: std::fmt::Debug + Send + Sync {
    /**
     * Validate and bind one call. Implementations reject non-constant arguments when their
     * native contract requires constants; the planner does not impose that rule on every
     * present or future table function.
     *
     * # Errors
     *
     * `ILLEGAL_TYPE_OF_ARGUMENT` for an unsupported argument type or unrepresentable value,
     * `INVALID_ARGUMENT` for a known invalid value such as a zero step, and a more specific
     * native cause where one exists.
     */
    fn bind(
        &self,
        name: &str,
        args: &[TableFunctionArgument],
        host: &dyn TableFunctionBindContext,
    ) -> Result<BoundTableFunction>;

    /**
     * Validate and bind one writable sink call for `INSERT INTO FUNCTION <name>(...)`.
     *
     * # Errors
     *
     * Defaults to `UNSUPPORTED_FEATURE` for read-only table functions.
     */
    fn bind_sink(
        &self,
        name: &str,
        _args: &[TableFunctionArgument],
        _input_schema: &InputSchema,
        _host: &dyn TableFunctionBindContext,
    ) -> Result<Arc<dyn TableFunctionSink>> {
        Err(Error::new(
            ErrorCode::UnsupportedFeature,
            format!("INSERT INTO FUNCTION {name} is not supported"),
        ))
    }
}

/** A shareable bound row source. Each execution opens an independent cursor. */
pub trait TableFunctionSource: std::fmt::Debug + Send + Sync {
    /**
     * Whether two opens with the same bound arguments produce the same rows in the same
     * order within one statement. Defaults to false so a new random or external source
     * cannot accidentally enable correlated-subquery memoization.
     */
    fn is_deterministic(&self) -> bool {
        false
    }

    /** Whether a NULL produced by this source denotes an absent field that takes a table DEFAULT. */
    fn missing_nulls(&self) -> bool {
        false
    }

    /**
     * Open the source lazily. No result rows are pulled during query planning. A source
     * with inferred columns may read its bounded schema sample while binding; execution
     * opens external resources separately through this cursor.
     *
     * # Errors
     *
     * The source's open-time I/O or validation errors retain their original codes.
     */
    fn open(&self) -> Result<Box<dyn TableFunctionCursor>>;

    /** Whether the planner may split this source across query workers. */
    fn supports_parallel(&self) -> bool {
        false
    }

    /** Split generation into independent row ranges without opening result rows. */
    fn morsels(&self, _min_rows: u64) -> Option<Arc<dyn TableFunctionMorsels>> {
        None
    }

    /** Open with projection and a trivial row limit available to block-wise sources. */
    fn open_projected(
        &self,
        columns: Option<&[usize]>,
        block_size: Option<usize>,
    ) -> Result<Box<dyn TableFunctionCursor>> {
        let _ = (columns, block_size);
        self.open()
    }
}

/** Independent ranges of a generated source, opened lazily by query workers. */
pub trait TableFunctionMorsels: std::fmt::Debug + Send + Sync {
    /** The number of ranges; an unbounded source returns `usize::MAX`. */
    fn len(&self) -> usize;

    /** Whether the source has zero ranges. */
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /** The exact or approximate total row count used for query progress. */
    fn total_rows(&self) -> Option<u64> {
        None
    }

    /** Open one range with optional logical projection and block-size pushdown. */
    fn open(
        &self,
        morsel: usize,
        columns: Option<&[usize]>,
        block_size: Option<usize>,
    ) -> Result<Box<dyn TableFunctionCursor + Send>>;
}

/** Execution resources available to a table source without exposing planner or storage internals. */
pub trait TableFunctionContext: FnContext {
    /** The current statement's memory budget; standalone tests default to unlimited. */
    fn memory(&self) -> MemoryTracker {
        MemoryTracker::unlimited()
    }

    /** Check the current statement's execution deadline before a potentially blocking pull. */
    fn check_deadline(&self) -> Result<()> {
        Ok(())
    }
}

/** A pull cursor whose retained memory belongs to one table-function execution. */
pub trait TableFunctionCursor {
    /**
     * Return the next local row, or `None` at end of input.
     *
     * `TableFunctionContext` supplies generated values, the statement memory budget, and
     * cancellation checks without exposing planner or executor internals.
     *
     * # Errors
     *
     * Propagates the source's read and row-generation errors unchanged.
     */
    fn next_row(&mut self, ctx: &mut dyn TableFunctionContext) -> Result<Option<Row>>;
}

/** Register every built-in table-function family. */
pub(crate) fn register(reg: &mut FunctionRegistry) {
    series::register(reg);
    basic::register(reg);
    expand::register(reg);
    catalog::register(reg);
    format::register(reg);
    file::register(reg);
    filesystem::register(reg);
    random::register(reg);
    url::register(reg);
    object_storage::register(reg);
}

/** The shared registration shape for table functions with an arity contract. */
pub(crate) fn add(
    reg: &mut FunctionRegistry,
    name: &str,
    arity: Arity,
    function: impl TableFunction + 'static,
) {
    reg.add_table(name, arity, std::sync::Arc::new(function));
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_fileformat::input::InputColumn;

    #[test]
    fn inference_cache_releases_schema_memory_with_its_statement() {
        let memory = MemoryTracker::new(4096);
        let resources = TableFunctionBindResources {
            memory: memory.clone(),
            ..Default::default()
        };
        resources
            .cache
            .insert(
                "http://localhost/events.csv",
                "csv_with_column_names",
                InputConfig::default(),
                &FormatOptions::default(),
                vec![InputColumn::new("id", DataType::Int64.make_nullable())],
                &resources.memory,
            )
            .unwrap();
        assert!(memory.used() > 0);
        drop(resources);
        assert_eq!(memory.used(), 0);
    }
}
