/*!
 * `system.client_connections`: one row per open native TCP or HTTP client connection of the
 * current server, from a snapshot of its connection registry. The table is empty for
 * embedded connections and when the server has connection collection disabled.
 */

use coordinator_types::{Result, Row, Value};

use crate::column::SystemColumn;
use crate::context::{SystemConnection, SystemContext};
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{nullable, string, uint};

/** The columns of `system.client_connections`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new(
        "connection_id",
        "UUID",
        "Unique identifier of the connection.",
    ),
    SystemColumn::new(
        "connection_protocol",
        "LowCardinality(String)",
        "Protocol of the connection: TCP (native protocol) or HTTP.",
    ),
    SystemColumn::new("peer_ip", "IPv6", "IP address of the client."),
    SystemColumn::new("peer_port", "UInt16", "TCP port of the client."),
    SystemColumn::new(
        "listen_port",
        "UInt16",
        "Server port that accepted the connection.",
    ),
    SystemColumn::new("user_name", "String", "Name of the authenticated user."),
    SystemColumn::new(
        "connection_state",
        "LowCardinality(String)",
        "Status of the connection: active while a query runs, idle between queries.",
    ),
    SystemColumn::new(
        "query_id",
        "String",
        "Identifier of the query running now; empty when the connection is idle.",
    ),
    SystemColumn::new(
        "client_application",
        "String",
        "Name of the client application from the native handshake.",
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
        "Patch version of the client.",
    ),
    SystemColumn::new(
        "connected_at",
        "DateTime",
        "Time when the server started to handle the socket.",
    ),
    SystemColumn::new(
        "last_query_at",
        "Nullable(DateTime)",
        "Start time of the last query; NULL before the first query.",
    ),
];

/** `system.client_connections`. */
pub(crate) struct Connections;

impl SystemTable for Connections {
    fn name(&self) -> &'static str {
        "client_connections"
    }

    fn engine(&self) -> &'static str {
        "SystemConnections"
    }

    fn comment(&self) -> &'static str {
        "Contains a list of open client connections of the native TCP and HTTP query interfaces."
    }

    fn columns(&self) -> &'static [SystemColumn] {
        COLUMNS
    }

    fn key_columns(&self) -> &'static [usize] {
        &[]
    }

    fn objects<'c>(
        &self,
        ctx: &dyn SystemContext<'c>,
        _filter: &SystemFilter,
    ) -> Result<Vec<Object<'c>>> {
        Ok(ctx
            .connections()
            .into_iter()
            .map(Object::Connection)
            .collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::Connection(connection) = object else {
            return Ok(());
        };
        out.push(row(connection, need));
        Ok(())
    }
}

/** Materialize one connection from the scan's immutable registry snapshot. */
fn row(connection: &SystemConnection, need: &Need) -> Row {
    let mut row = Cells::new(need);
    row.put(|| Value::from_u128(connection.connection_id))
        .put(|| string(&connection.protocol))
        .put(|| Value::from_u128(connection.client_address))
        .put(|| uint(u64::from(connection.client_port)))
        .put(|| uint(u64::from(connection.server_port)))
        .put(|| string(&connection.user))
        .put(|| {
            string(if connection.query_id.is_empty() {
                "idle"
            } else {
                "active"
            })
        })
        .put(|| string(&connection.query_id))
        .put(|| string(&connection.client_name))
        .put(|| uint(connection.client_version_major))
        .put(|| uint(connection.client_version_minor))
        .put(|| uint(connection.client_version_patch))
        .put(|| uint(connection.connected_time))
        .put(|| nullable(connection.last_query_time));
    row.finish()
}
