/*!
 * `system.metastore`: live Raft consensus, quorum health, catalog version, and topology
 * version state for the embedded metastore, populated from the server's [`MetastoreSource`].
 * Empty for standalone servers without `<cluster>` and for embedded connections.
 */

use coordinator_types::{Result, Row};

use crate::column::SystemColumn;
use crate::context::SystemContext;
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{flag, string, uint};

/** The columns of `system.metastore`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new(
        "node_id",
        "String",
        "Cluster node identifier of this server.",
    ),
    SystemColumn::new(
        "raft_id",
        "UInt64",
        "Deterministic numeric Raft member ID for this server.",
    ),
    SystemColumn::new(
        "role",
        "LowCardinality(String)",
        "Current Raft role: leader, follower, candidate, learner, bootstrapping, or standalone.",
    ),
    SystemColumn::new(
        "leader_id",
        "String",
        "Node ID of the current Raft metastore leader, or empty while electing.",
    ),
    SystemColumn::new("current_term", "UInt64", "Current Raft election term."),
    SystemColumn::new(
        "last_log_index",
        "UInt64",
        "Index of the newest entry appended to the local Raft WAL.",
    ),
    SystemColumn::new(
        "committed_index",
        "UInt64",
        "Highest Raft log index applied to the local metastore state machine.",
    ),
    SystemColumn::new(
        "applied_catalog_version",
        "UInt64",
        "Latest metastore DDL catalog version applied to this node's local catalog.",
    ),
    SystemColumn::new(
        "committed_catalog_version",
        "UInt64",
        "Latest metastore DDL catalog version committed by the Raft quorum.",
    ),
    SystemColumn::new(
        "topology_version",
        "UInt64",
        "Monotonic topology version incremented on node membership or failover changes.",
    ),
    SystemColumn::new(
        "voters_count",
        "UInt64",
        "Number of voting Raft members in the current quorum configuration.",
    ),
    SystemColumn::new(
        "learners_count",
        "UInt64",
        "Number of non-voting Raft learners replicating metastore state.",
    ),
    SystemColumn::new(
        "quorum_healthy",
        "UInt8",
        "1 when the metastore has an active leader and healthy consensus state, 0 otherwise.",
    ),
    SystemColumn::new(
        "cluster_version",
        "String",
        "Authoritative active cluster compatibility version governing rolling-upgrade feature gates.",
    ),
    SystemColumn::new(
        "upgrade_state",
        "LowCardinality(String)",
        "Cluster rolling-upgrade lifecycle state: stable or upgrading.",
    ),
    SystemColumn::new(
        "target_cluster_version",
        "String",
        "Target cluster compatibility version while upgrading, or empty when stable.",
    ),
    SystemColumn::new(
        "mixed_versions",
        "UInt8",
        "1 when cluster members currently report more than one binary or compatibility version, 0 otherwise.",
    ),
];

/** `system.metastore`. */
pub(crate) struct Metastore;

impl SystemTable for Metastore {
    fn name(&self) -> &'static str {
        "metastore"
    }

    fn engine(&self) -> &'static str {
        "SystemMetastore"
    }

    fn comment(&self) -> &'static str {
        "Contains live embedded Raft metastore consensus state, quorum health, catalog version, and topology version."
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
        Ok(ctx.metastore().into_iter().map(Object::Metastore).collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::Metastore(row_data) = object else {
            return Ok(());
        };
        let mut row = Cells::new(need);
        row.put(|| string(&row_data.node_id))
            .put(|| uint(row_data.raft_id))
            .put(|| string(&row_data.role))
            .put(|| string(&row_data.leader_id))
            .put(|| uint(row_data.current_term))
            .put(|| uint(row_data.last_log_index))
            .put(|| uint(row_data.committed_index))
            .put(|| uint(row_data.applied_catalog_version))
            .put(|| uint(row_data.committed_catalog_version))
            .put(|| uint(row_data.topology_version))
            .put(|| uint(row_data.voters_count))
            .put(|| uint(row_data.learners_count))
            .put(|| flag(row_data.quorum_healthy))
            .put(|| string(&row_data.cluster_version))
            .put(|| string(&row_data.upgrade_state))
            .put(|| string(&row_data.target_cluster_version))
            .put(|| flag(row_data.mixed_versions));
        out.push(row.finish());
        Ok(())
    }
}
