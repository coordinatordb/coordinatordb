/*!
 * `system.materialized_view_refreshes`: live status, timing, mode, and error diagnostics
 * for materialized views on this server.
 */

use coordinator_types::{Result, Row, Value};

use crate::column::SystemColumn;
use crate::context::{SystemContext, SystemMvRefresh};
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{string, uint};

/** The columns of `system.materialized_view_refreshes`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new(
        "database",
        "String",
        "Database containing the materialized view.",
    ),
    SystemColumn::new("view", "String", "Materialized view name."),
    SystemColumn::new("uuid", "UUID", "Stable UUID of the materialized view."),
    SystemColumn::new(
        "status",
        "LowCardinality(String)",
        "Current refresh state: Scheduled, Running, Paused, Failed, or Idle.",
    ),
    SystemColumn::new(
        "mode",
        "LowCardinality(String)",
        "Refresh mode: Replace, Append, or Incremental.",
    ),
    SystemColumn::new(
        "refresh_period_ms",
        "UInt64",
        "Configured refresh interval in milliseconds (0 for manual or incremental views).",
    ),
    SystemColumn::new(
        "last_refresh_time",
        "Nullable(DateTime)",
        "Unix timestamp in seconds when the latest refresh finished, or NULL if never refreshed.",
    ),
    SystemColumn::new(
        "last_refresh_duration_ms",
        "UInt64",
        "Duration of the latest refresh in milliseconds.",
    ),
    SystemColumn::new(
        "last_success_time",
        "Nullable(DateTime)",
        "Unix timestamp in seconds of the latest successful refresh, or NULL.",
    ),
    SystemColumn::new(
        "next_refresh_time",
        "Nullable(DateTime)",
        "Unix timestamp in seconds of the next scheduled refresh, or NULL.",
    ),
    SystemColumn::new(
        "refresh_count",
        "UInt64",
        "Total number of completed refreshes since server start.",
    ),
    SystemColumn::new(
        "retry_count",
        "UInt64",
        "Consecutive failed refresh attempts since the last success.",
    ),
    SystemColumn::new(
        "written_rows",
        "UInt64",
        "Number of rows written during the latest refresh.",
    ),
    SystemColumn::new(
        "exception",
        "String",
        "Error message from the latest failed refresh, or empty string.",
    ),
];

/** `system.materialized_view_refreshes`. */
pub(crate) struct MaterializedViewRefreshes;

impl SystemTable for MaterializedViewRefreshes {
    fn name(&self) -> &'static str {
        "materialized_view_refreshes"
    }

    fn engine(&self) -> &'static str {
        "SystemMaterializedViewRefreshes"
    }

    fn comment(&self) -> &'static str {
        "Contains refresh schedule state, history, and diagnostics for materialized views."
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
            .mv_refreshes()
            .into_iter()
            .map(Object::MvRefresh)
            .collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::MvRefresh(info) = object else {
            return Ok(());
        };
        out.push(row(info, need));
        Ok(())
    }
}

fn opt_datetime(secs: Option<i64>) -> Value {
    match secs {
        Some(s) if s >= 0 => Value::UInt64(s as u64),
        _ => Value::Null,
    }
}

fn row(info: &SystemMvRefresh, need: &Need) -> Row {
    let mut row = Cells::new(need);
    row.put(|| string(&info.database))
        .put(|| string(&info.view))
        .put(|| Value::from_u128(info.uuid))
        .put(|| string(&info.status))
        .put(|| string(&info.mode))
        .put(|| uint(info.refresh_period_ms))
        .put(|| opt_datetime(info.last_refresh_time))
        .put(|| uint(info.last_refresh_duration_ms))
        .put(|| opt_datetime(info.last_success_time))
        .put(|| opt_datetime(info.next_refresh_time))
        .put(|| uint(info.refresh_count))
        .put(|| uint(info.retry_count))
        .put(|| uint(info.written_rows))
        .put(|| string(&info.exception));
    row.finish()
}
