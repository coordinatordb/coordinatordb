/*!
 * `system.nodes`: one row per configured cluster node (the local node, its replicas, and
 * every remote shard primary and replica), populated live from the server's [`NodeSource`].
 * Empty for standalone servers without `<cluster>` and for embedded connections.
 */

use coordinator_types::{Result, Row};

use crate::column::SystemColumn;
use crate::context::SystemContext;
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{flag, nullable, string, uint};

/** The columns of `system.nodes`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new(
        "shard_id",
        "String",
        "Identifier of the shard this node belongs to.",
    ),
    SystemColumn::new(
        "node_id",
        "String",
        "Configured or inferred identifier of the node.",
    ),
    SystemColumn::new(
        "role",
        "LowCardinality(String)",
        "Role of the node within its shard: local, primary, or replica.",
    ),
    SystemColumn::new(
        "address",
        "String",
        "Configured host:port address for remote nodes; empty for the local node.",
    ),
    SystemColumn::new(
        "is_local",
        "UInt8",
        "1 for the current server, 0 for remote nodes.",
    ),
    SystemColumn::new(
        "is_alive",
        "UInt8",
        "1 when the latest health probe succeeded, 0 otherwise.",
    ),
    SystemColumn::new(
        "is_readonly",
        "UInt8",
        "1 when the node reported read-only mode in its latest status probe.",
    ),
    SystemColumn::new(
        "weight",
        "UInt32",
        "Configured relative weight of the node.",
    ),
    SystemColumn::new(
        "max_disk_usage_percent",
        "UInt8",
        "Disk usage percentage ceiling above which INSERT placement skips this node.",
    ),
    SystemColumn::new(
        "free_bytes",
        "UInt64",
        "Latest observed available filesystem bytes on this node.",
    ),
    SystemColumn::new(
        "total_bytes",
        "UInt64",
        "Latest observed total filesystem bytes on this node.",
    ),
    SystemColumn::new(
        "used_percent",
        "UInt8",
        "Latest observed filesystem usage percentage (0..=100).",
    ),
    SystemColumn::new(
        "server_version",
        "String",
        "CoordinatorDB version reported by the node.",
    ),
    SystemColumn::new(
        "consecutive_failures",
        "UInt32",
        "Number of consecutive failed health probes or transport attempts.",
    ),
    SystemColumn::new(
        "last_checked_at",
        "Nullable(DateTime)",
        "Unix timestamp of the latest health probe, or NULL before the first probe.",
    ),
    SystemColumn::new(
        "last_error",
        "String",
        "Error text from the latest failed probe or empty when healthy.",
    ),
    SystemColumn::new(
        "epoch",
        "UInt64",
        "Latest observed shard fencing epoch reported by the node.",
    ),
    SystemColumn::new(
        "applied_lsn",
        "UInt64",
        "Latest replication LSN committed or applied on this node.",
    ),
    SystemColumn::new(
        "lag_ms",
        "UInt64",
        "Estimated replication lag in milliseconds reported by the node.",
    ),
    SystemColumn::new(
        "replication_state",
        "LowCardinality(String)",
        "Reported replication lifecycle state (standalone, primary, streaming, bootstrapping, fenced, etc.).",
    ),
    SystemColumn::new(
        "metastore_role",
        "LowCardinality(String)",
        "Embedded Raft metastore role for this node (leader, follower, learner, candidate, or empty).",
    ),
    SystemColumn::new(
        "catalog_version",
        "UInt64",
        "Latest metastore DDL catalog version applied on this node.",
    ),
    SystemColumn::new(
        "protocol_version",
        "UInt32",
        "Highest native wire protocol version advertised by this node.",
    ),
    SystemColumn::new(
        "min_cluster_version",
        "String",
        "Oldest cluster compatibility version supported by this node's binary.",
    ),
    SystemColumn::new(
        "max_cluster_version",
        "String",
        "Newest cluster compatibility version supported by this node's binary.",
    ),
    SystemColumn::new(
        "is_draining",
        "UInt8",
        "1 when this node is draining for graceful shutdown or rolling upgrade, 0 otherwise.",
    ),
];

/** `system.nodes`. */
pub(crate) struct Nodes;

impl SystemTable for Nodes {
    fn name(&self) -> &'static str {
        "nodes"
    }

    fn engine(&self) -> &'static str {
        "SystemNodes"
    }

    fn comment(&self) -> &'static str {
        "Contains configured cluster nodes, shards, replicas, and live disk-capacity health snapshots."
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
        Ok(ctx.nodes().into_iter().map(Object::Node).collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::Node(node) = object else {
            return Ok(());
        };
        let mut row = Cells::new(need);
        row.put(|| string(&node.shard_id))
            .put(|| string(&node.node_id))
            .put(|| string(&node.role))
            .put(|| string(&node.address))
            .put(|| flag(node.is_local))
            .put(|| flag(node.is_alive))
            .put(|| flag(node.is_readonly))
            .put(|| uint(u64::from(node.weight)))
            .put(|| uint(u64::from(node.max_disk_usage_percent)))
            .put(|| uint(node.free_bytes))
            .put(|| uint(node.total_bytes))
            .put(|| uint(u64::from(node.used_percent)))
            .put(|| string(&node.server_version))
            .put(|| uint(u64::from(node.consecutive_failures)))
            .put(|| nullable(node.last_checked_at))
            .put(|| string(&node.last_error))
            .put(|| uint(node.epoch))
            .put(|| uint(node.applied_lsn))
            .put(|| uint(node.lag_ms))
            .put(|| string(&node.replication_state))
            .put(|| string(&node.metastore_role))
            .put(|| uint(node.catalog_version))
            .put(|| uint(u64::from(node.protocol_version)))
            .put(|| string(&node.min_cluster_version))
            .put(|| string(&node.max_cluster_version))
            .put(|| flag(node.is_draining));
        out.push(row.finish());
        Ok(())
    }
}
