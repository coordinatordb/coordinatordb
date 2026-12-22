/*!
 * `system.async_inserts`: live collecting/flushing buckets and bounded recent flush
 * history of the asynchronous insert buffer.
 */

use coordinator_types::{Result, Row, Value};

use crate::column::SystemColumn;
use crate::context::{SystemAsyncInsert, SystemContext};
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{string, uint};

/** The columns of `system.async_inserts`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new("bucket_id", "UInt64", "Monotonic queue bucket identifier."),
    SystemColumn::new("database", "String", "Target database name."),
    SystemColumn::new("table", "String", "Target table name."),
    SystemColumn::new("table_id", "UUID", "Stable target table UUID."),
    SystemColumn::new(
        "metadata_revision",
        "UInt64",
        "Table catalog metadata revision for this bucket.",
    ),
    SystemColumn::new(
        "status",
        "LowCardinality(String)",
        "Explicit bucket state: Collecting, Flushing, Completed, or Failed.",
    ),
    SystemColumn::new(
        "entries",
        "UInt64",
        "Number of coalesced INSERT requests in this bucket.",
    ),
    SystemColumn::new("rows", "UInt64", "Total rows in this bucket."),
    SystemColumn::new(
        "bytes",
        "UInt64",
        "Total memory-tracked columnar bytes in this bucket.",
    ),
    SystemColumn::new(
        "first_update",
        "DateTime64(3)",
        "Wall-clock UTC timestamp (milliseconds) when the first entry joined this bucket.",
    ),
    SystemColumn::new(
        "last_update",
        "DateTime64(3)",
        "Wall-clock UTC timestamp (milliseconds) when the most recent entry joined this bucket.",
    ),
    SystemColumn::new(
        "flush_trigger",
        "LowCardinality(String)",
        "Flush trigger cause (empty while Collecting).",
    ),
    SystemColumn::new(
        "flush_duration_ms",
        "UInt64",
        "Flush duration in milliseconds (0 while Collecting).",
    ),
    SystemColumn::new(
        "error_code",
        "UInt16",
        "Numeric ErrorCode if Failed, otherwise 0.",
    ),
    SystemColumn::new(
        "error_message",
        "String",
        "Error message if Failed, otherwise empty string.",
    ),
];

/** `system.async_inserts`. */
pub(crate) struct AsyncInserts;

impl SystemTable for AsyncInserts {
    fn name(&self) -> &'static str {
        "async_inserts"
    }

    fn engine(&self) -> &'static str {
        "SystemAsyncInserts"
    }

    fn comment(&self) -> &'static str {
        "Contains live collecting/flushing buckets and recent flush history for asynchronous inserts."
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
            .async_inserts()
            .into_iter()
            .map(Object::AsyncInsert)
            .collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::AsyncInsert(info) = object else {
            return Ok(());
        };
        out.push(row(info, need));
        Ok(())
    }
}

fn row(info: &SystemAsyncInsert, need: &Need) -> Row {
    let mut row = Cells::new(need);
    row.put(|| uint(info.bucket_id))
        .put(|| string(&info.database))
        .put(|| string(&info.table))
        .put(|| Value::from_u128(info.table_id))
        .put(|| uint(info.metadata_revision))
        .put(|| string(&info.status))
        .put(|| uint(info.entries))
        .put(|| uint(info.rows))
        .put(|| uint(info.bytes))
        .put(|| Value::Int64(info.first_update_ms))
        .put(|| Value::Int64(info.last_update_ms))
        .put(|| string(&info.flush_trigger))
        .put(|| uint(info.flush_duration_ms))
        .put(|| uint(u64::from(info.error_code)))
        .put(|| string(&info.error_message));
    row.finish()
}
