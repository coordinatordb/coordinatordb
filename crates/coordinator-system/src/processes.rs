/*! `system.running_queries`: a live, read-only snapshot of the process-wide running-query list. */

use coordinator_types::{Result, Row, Value};

use crate::column::SystemColumn;
use crate::context::SystemContext;
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::process_list::SystemProcess;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{flag, string, uint};

const INTERFACE_TYPE: &str = "Enum8('Unknown' = 0, 'TCP' = 1, 'HTTP' = 2, 'gRPC' = 3, 'MySQL' = 4, 'PostgreSQL' = 5, 'Local' = 6, 'TCP_Interserver' = 7, 'Prometheus' = 8, 'Background' = 9, 'ArrowFlight' = 10, 'IcebergRESTCatalog' = 11)";
const HTTP_METHOD_TYPE: &str = "Enum8('UNKNOWN' = 0, 'GET' = 1, 'POST' = 2, 'OPTIONS' = 3, 'HEAD' = 4, 'PUT' = 5, 'DELETE' = 6, 'TRACE' = 7, 'CONNECT' = 8, 'PATCH' = 9)";

/** The columns of `system.running_queries`, in the engine's order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new(
        "is_root_query",
        "UInt8",
        "Whether the query is an initial (top-level) query rather than a child query.",
    ),
    SystemColumn::new("user_name", "String", "The user who made the query."),
    SystemColumn::new("query_id", "String", "Query ID, if defined."),
    SystemColumn::new("peer_ip", "IPv6", "The IP address the query was made from."),
    SystemColumn::new("peer_port", "UInt16", "The client port."),
    SystemColumn::new(
        "root_user_name",
        "String",
        "Name of the user who ran the initial query in the same query chain.",
    ),
    SystemColumn::new(
        "initial_query_id",
        "String",
        "ID of the initial query in the same query chain.",
    ),
    SystemColumn::new(
        "root_client_ip",
        "IPv6",
        "IP address from which the initial query was launched.",
    ),
    SystemColumn::new(
        "root_client_port",
        "UInt16",
        "Client port from which the initial query was launched.",
    ),
    SystemColumn::new(
        "client_interface",
        INTERFACE_TYPE,
        "The interface which was used to send the query, as reported by the client.",
    ),
    SystemColumn::new(
        "client_os_user",
        "String",
        "Operating system username who runs the client.",
    ),
    SystemColumn::new("peer_hostname", "String", "Hostname of the client machine."),
    SystemColumn::new("client_application", "String", "The client name."),
    SystemColumn::new(
        "invoking_agent",
        "LowCardinality(String)",
        "The AI coding agent that invoked the client, or an empty string.",
    ),
    SystemColumn::new(
        "client_protocol_revision",
        "UInt64",
        "Revision of the client.",
    ),
    SystemColumn::new(
        "client_major_version",
        "UInt64",
        "Major version of the client.",
    ),
    SystemColumn::new(
        "client_minor_version",
        "UInt64",
        "Minor version of the client.",
    ),
    SystemColumn::new(
        "client_patch_version",
        "UInt64",
        "Patch component of the client version.",
    ),
    SystemColumn::new(
        "request_method",
        HTTP_METHOD_TYPE,
        "HTTP method that initiated the query, or UNKNOWN for another interface.",
    ),
    SystemColumn::new(
        "user_agent",
        "String",
        "HTTP UserAgent passed in the query.",
    ),
    SystemColumn::new(
        "request_referer",
        "String",
        "HTTP Referer passed in the query.",
    ),
    SystemColumn::new(
        "forwarded_for_header",
        "String",
        "HTTP X-Forwarded-For passed in the query.",
    ),
    SystemColumn::new(
        "query_quota_key",
        "String",
        "The quota key specified for the query.",
    ),
    SystemColumn::new(
        "forwarding_depth",
        "UInt64",
        "The number of times the query was retransmitted between nodes.",
    ),
    SystemColumn::new(
        "elapsed_seconds",
        "Float64",
        "Seconds since request execution started.",
    ),
    SystemColumn::new(
        "cancellation_requested",
        "UInt8",
        "Whether query cancellation was requested.",
    ),
    SystemColumn::new(
        "response_sent",
        "UInt8",
        "Whether all data was sent to the client.",
    ),
    SystemColumn::new(
        "rows_read",
        "UInt64",
        "The number of rows read from sources.",
    ),
    SystemColumn::new(
        "bytes_read",
        "UInt64",
        "The number of uncompressed bytes read from sources.",
    ),
    SystemColumn::new(
        "estimated_rows_to_read",
        "UInt64",
        "Approximation of the total number of rows to read.",
    ),
    SystemColumn::new(
        "rows_written",
        "UInt64",
        "The number of rows written to storage.",
    ),
    SystemColumn::new(
        "bytes_written",
        "UInt64",
        "The number of bytes written to storage.",
    ),
    SystemColumn::new(
        "memory_bytes",
        "Int64",
        "Amount of tracked RAM the query currently uses.",
    ),
    SystemColumn::new(
        "peak_memory_bytes",
        "Int64",
        "The query's peak tracked memory usage.",
    ),
    SystemColumn::new(
        "reclaimable_memory_bytes",
        "Int64",
        "The current reclaimable memory of spilling operators.",
    ),
    SystemColumn::new(
        "query_text",
        "String",
        "The query text; INSERT data is not included.",
    ),
    SystemColumn::new(
        "query_fingerprint",
        "UInt64",
        "A hash identical for queries that differ only by literal values.",
    ),
    SystemColumn::new(
        "statement_kind",
        "String",
        "The kind of the query, such as Select or Insert.",
    ),
    SystemColumn::new(
        "thread_ids",
        "Array(UInt64)",
        "Identifiers of all threads that participated in the query.",
    ),
    SystemColumn::new(
        "peak_thread_count",
        "UInt64",
        "Maximum number of simultaneous threads executing the query.",
    ),
    SystemColumn::new(
        "profile_counters",
        "Map(LowCardinality(String), UInt64)",
        "Profile events calculated for this query.",
    ),
    SystemColumn::new(
        "query_settings",
        "Map(LowCardinality(String), LowCardinality(String))",
        "Modified query settings and their effective values.",
    ),
    SystemColumn::new(
        "database_name",
        "String",
        "The current database of the query.",
    ),
    SystemColumn::new(
        "is_internal_query",
        "UInt8",
        "Whether this is an auxiliary query executed internally.",
    ),
    SystemColumn::map_keys("counter_names", "Array(String)", "profile_counters"),
    SystemColumn::map_values("counter_values", "Array(UInt64)", "profile_counters"),
    SystemColumn::map_keys("setting_names", "Array(String)", "query_settings"),
    SystemColumn::map_values("setting_values", "Array(String)", "query_settings"),
];

const QUERY_ID: usize = 2;

pub(crate) struct Processes;

impl SystemTable for Processes {
    fn name(&self) -> &'static str {
        "running_queries"
    }

    fn engine(&self) -> &'static str {
        "SystemProcesses"
    }

    fn comment(&self) -> &'static str {
        "Contains information about queries currently executing on the server."
    }

    fn columns(&self) -> &'static [SystemColumn] {
        COLUMNS
    }

    fn key_columns(&self) -> &'static [usize] {
        &[QUERY_ID]
    }

    fn objects<'c>(
        &self,
        ctx: &dyn SystemContext<'c>,
        filter: &SystemFilter,
    ) -> Result<Vec<Object<'c>>> {
        Ok(ctx
            .processes()
            .into_iter()
            .filter(|process| filter.allows(QUERY_ID, process.query_id.as_bytes()))
            .map(|process| Object::Process(Box::new(process)))
            .collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::Process(process) = object else {
            return Ok(());
        };
        out.push(row(process, need));
        Ok(())
    }
}

fn row(process: &SystemProcess, need: &Need) -> Row {
    let mut row = Cells::new(need);
    row.put(|| flag(process.is_initial_query))
        .put(|| string(&process.user))
        .put(|| string(&process.query_id))
        .put(|| Value::from_u128(process.address))
        .put(|| uint(u64::from(process.port)))
        .put(|| string(&process.initial_user))
        .put(|| string(&process.initial_query_id))
        .put(|| Value::from_u128(process.initial_address))
        .put(|| uint(u64::from(process.initial_port)))
        .put(|| Value::Int64(process.interface))
        .put(|| string(&process.os_user))
        .put(|| string(&process.client_hostname))
        .put(|| string(&process.client_name))
        .put(|| string(&process.client_agent))
        .put(|| uint(process.client_revision))
        .put(|| uint(process.client_version_major))
        .put(|| uint(process.client_version_minor))
        .put(|| uint(process.client_version_patch))
        .put(|| Value::Int64(process.http_method))
        .put(|| string(&process.http_user_agent))
        .put(|| string(&process.http_referer))
        .put(|| string(&process.forwarded_for))
        .put(|| string(&process.quota_key))
        .put(|| uint(process.distributed_depth))
        .put(|| Value::Float64(process.elapsed))
        .put(|| flag(process.is_cancelled))
        .put(|| flag(process.is_all_data_sent))
        .put(|| uint(process.read_rows))
        .put(|| uint(process.read_bytes))
        .put(|| uint(process.total_rows_approx))
        .put(|| uint(process.written_rows))
        .put(|| uint(process.written_bytes))
        .put(|| Value::Int64(process.memory_usage))
        .put(|| Value::Int64(process.peak_memory_usage))
        .put(|| Value::Int64(process.spillable_memory_bytes))
        .put(|| string(&process.query))
        .put(|| uint(process.normalized_query_hash))
        .put(|| string(process.query_kind))
        .put(|| {
            Value::Array(
                process
                    .thread_ids
                    .iter()
                    .copied()
                    .map(Value::UInt64)
                    .collect(),
            )
        })
        .put(|| uint(process.peak_threads_usage))
        .put(|| {
            Value::Map(
                process
                    .profile_events
                    .iter()
                    .map(|(name, value)| (string(name), uint(*value)))
                    .collect(),
            )
        })
        .put(|| {
            Value::Map(
                process
                    .settings
                    .iter()
                    .map(|(name, value)| (string(name), string(value)))
                    .collect(),
            )
        })
        .put(|| string(&process.current_database))
        .put(|| flag(process.is_internal));
    row.finish()
}
