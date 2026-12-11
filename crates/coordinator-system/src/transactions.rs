/*!
 * `system.transactions`: one row per active explicit transaction on this database instance,
 * from a snapshot of the transaction registry.
 */

use coordinator_types::{Result, Row, Value};

use crate::column::SystemColumn;
use crate::context::{SystemContext, SystemTransaction};
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{string, uint};

/** The columns of `system.transactions`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new(
        "tx_id",
        "UInt64",
        "Unique monotonic identifier of the active transaction.",
    ),
    SystemColumn::new(
        "user",
        "String",
        "Authenticated user owning the transaction.",
    ),
    SystemColumn::new(
        "database",
        "String",
        "Current database of the session running the transaction.",
    ),
    SystemColumn::new(
        "state",
        "LowCardinality(String)",
        "Current state of the transaction: active, aborted, or committing.",
    ),
    SystemColumn::new(
        "mode",
        "LowCardinality(String)",
        "Access mode of the transaction: READ WRITE or READ ONLY.",
    ),
    SystemColumn::new(
        "started_at",
        "DateTime",
        "Unix timestamp in seconds when the transaction started.",
    ),
    SystemColumn::new(
        "elapsed_seconds",
        "Float64",
        "Elapsed wall-clock time in seconds since the transaction started.",
    ),
    SystemColumn::new(
        "snapshot_lsn",
        "UInt64",
        "MVCC snapshot sequence number pinned by the transaction.",
    ),
    SystemColumn::new(
        "savepoints",
        "UInt64",
        "Number of active savepoints in the transaction.",
    ),
    SystemColumn::new(
        "tables_modified",
        "UInt64",
        "Number of distinct tables modified by the transaction so far.",
    ),
];

/** `system.transactions`. */
pub(crate) struct Transactions;

impl SystemTable for Transactions {
    fn name(&self) -> &'static str {
        "transactions"
    }

    fn engine(&self) -> &'static str {
        "SystemTransactions"
    }

    fn comment(&self) -> &'static str {
        "Contains a list of active explicit transactions on this database instance."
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
            .transactions()
            .into_iter()
            .map(Object::Transaction)
            .collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::Transaction(tx) = object else {
            return Ok(());
        };
        out.push(row(tx, need));
        Ok(())
    }
}

/** Materialize one active transaction row from the scan's immutable snapshot. */
fn row(tx: &SystemTransaction, need: &Need) -> Row {
    let mut row = Cells::new(need);
    row.put(|| uint(tx.tx_id))
        .put(|| string(&tx.user))
        .put(|| string(&tx.database))
        .put(|| string(&tx.state))
        .put(|| string(&tx.mode))
        .put(|| uint(tx.started_at))
        .put(|| Value::Float64(tx.elapsed_seconds))
        .put(|| uint(tx.snapshot_lsn))
        .put(|| uint(tx.savepoints))
        .put(|| uint(tx.tables_modified));
    row.finish()
}
