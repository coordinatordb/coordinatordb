/*!
 * `system.distributed_transactions`: one row per active cluster-wide 2PC transaction
 * coordinated by this server, from a snapshot of the [`DistributedTransactionSource`].
 */

use coordinator_types::{Result, Row, Value};

use crate::column::SystemColumn;
use crate::context::{SystemContext, SystemDistributedTransaction};
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{string, strings, uint};

/** The columns of `system.distributed_transactions`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new(
        "gtx_id",
        "String",
        "Globally unique 128-bit hex identifier of the distributed transaction.",
    ),
    SystemColumn::new(
        "coordinator_node",
        "String",
        "Cluster node ID coordinating this distributed transaction.",
    ),
    SystemColumn::new(
        "state",
        "LowCardinality(String)",
        "Current 2PC state: active, aborted, preparing, committing, or aborting.",
    ),
    SystemColumn::new(
        "mode",
        "LowCardinality(String)",
        "Access mode of the transaction: READ WRITE or READ ONLY.",
    ),
    SystemColumn::new(
        "started_at",
        "DateTime",
        "Unix timestamp in seconds when the distributed transaction started.",
    ),
    SystemColumn::new(
        "elapsed_seconds",
        "Float64",
        "Elapsed wall-clock time in seconds since the transaction started.",
    ),
    SystemColumn::new(
        "participants",
        "Array(String)",
        "Shard node IDs enlisted in this distributed transaction.",
    ),
    SystemColumn::new(
        "dirty_participants",
        "Array(String)",
        "Participant node IDs that have uncommitted writes staged.",
    ),
    SystemColumn::new(
        "savepoints",
        "UInt64",
        "Number of active savepoints in the distributed transaction.",
    ),
];

/** `system.distributed_transactions`. */
pub(crate) struct DistributedTransactions;

impl SystemTable for DistributedTransactions {
    fn name(&self) -> &'static str {
        "distributed_transactions"
    }

    fn engine(&self) -> &'static str {
        "SystemDistributedTransactions"
    }

    fn comment(&self) -> &'static str {
        "Contains a list of active distributed 2PC transactions coordinated by this node."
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
            .distributed_transactions()
            .into_iter()
            .map(Object::DistributedTransaction)
            .collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::DistributedTransaction(tx) = object else {
            return Ok(());
        };
        out.push(row(tx, need));
        Ok(())
    }
}

fn row(tx: &SystemDistributedTransaction, need: &Need) -> Row {
    let mut cells = Cells::new(need);
    cells
        .put(|| string(&tx.gtx_id))
        .put(|| string(&tx.coordinator_node))
        .put(|| string(&tx.state))
        .put(|| string(&tx.mode))
        .put(|| uint(tx.started_at))
        .put(|| Value::Float64(tx.elapsed_seconds))
        .put(|| strings(tx.participants.iter().map(String::as_str)))
        .put(|| strings(tx.dirty_participants.iter().map(String::as_str)))
        .put(|| uint(tx.savepoints));
    cells.finish()
}
