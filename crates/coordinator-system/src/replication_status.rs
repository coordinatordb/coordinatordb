/*!
 * `system.replication_status`: live per-shard primary->replica streaming progress and
 * replica receiver state, populated from the server's [`ReplicationSource`].
 * Empty for standalone servers without replication and for embedded connections.
 */

use coordinator_types::{Result, Row};

use crate::column::SystemColumn;
use crate::context::SystemContext;
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{nullable, string, uint};

/** The columns of `system.replication_status`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new("shard_id", "String", "Identifier of the shard."),
    SystemColumn::new(
        "peer_id",
        "String",
        "Replica ID (on a primary) or primary/self ID (on a replica).",
    ),
    SystemColumn::new(
        "role",
        "LowCardinality(String)",
        "Local replication role: primary or replica.",
    ),
    SystemColumn::new(
        "state",
        "LowCardinality(String)",
        "Current stream state: standalone, primary, connecting, bootstrapping, streaming, paused, fenced, or error.",
    ),
    SystemColumn::new("epoch", "UInt64", "Current shard fencing epoch."),
    SystemColumn::new("head_lsn", "UInt64", "Latest LSN on the shard primary."),
    SystemColumn::new("sent_lsn", "UInt64", "Latest LSN sent to this peer."),
    SystemColumn::new(
        "acked_lsn",
        "UInt64",
        "Latest LSN acknowledged by this peer.",
    ),
    SystemColumn::new(
        "applied_lsn",
        "UInt64",
        "Latest LSN durably applied on the replica.",
    ),
    SystemColumn::new(
        "lag_lsn",
        "UInt64",
        "Number of LSN entries behind head_lsn.",
    ),
    SystemColumn::new(
        "lag_ms",
        "UInt64",
        "Estimated replication lag in milliseconds.",
    ),
    SystemColumn::new(
        "bytes_sent",
        "UInt64",
        "Total replication payload bytes transferred in this session.",
    ),
    SystemColumn::new(
        "last_ack_at",
        "Nullable(DateTime)",
        "Unix timestamp of the latest replication ACK, or NULL.",
    ),
    SystemColumn::new(
        "last_error",
        "String",
        "Latest replication transport or apply error, or empty when healthy.",
    ),
];

/** `system.replication_status`. */
pub(crate) struct ReplicationStatus;

impl SystemTable for ReplicationStatus {
    fn name(&self) -> &'static str {
        "replication_status"
    }

    fn engine(&self) -> &'static str {
        "SystemReplicationStatus"
    }

    fn comment(&self) -> &'static str {
        "Contains live per-shard primary and replica replication progress, LSNs, lag, and errors."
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
            .replication_status()
            .into_iter()
            .map(Object::Replication)
            .collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::Replication(row_data) = object else {
            return Ok(());
        };
        let mut row = Cells::new(need);
        row.put(|| string(&row_data.shard_id))
            .put(|| string(&row_data.peer_id))
            .put(|| string(&row_data.role))
            .put(|| string(&row_data.state))
            .put(|| uint(row_data.epoch))
            .put(|| uint(row_data.head_lsn))
            .put(|| uint(row_data.sent_lsn))
            .put(|| uint(row_data.acked_lsn))
            .put(|| uint(row_data.applied_lsn))
            .put(|| uint(row_data.lag_lsn))
            .put(|| uint(row_data.lag_ms))
            .put(|| uint(row_data.bytes_sent))
            .put(|| nullable(row_data.last_ack_at))
            .put(|| string(&row_data.last_error));
        out.push(row.finish());
        Ok(())
    }
}
