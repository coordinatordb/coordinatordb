/*!
 * `system.quota_usage`: live per-interval resource quota consumption and limits.
 */

use coordinator_types::{Result, Row, Value};

use crate::column::SystemColumn;
use crate::context::{SystemContext, SystemQuotaUsage};
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{nullable, string, uint};

/** Column index of `quota_name` (pushdown key). */
const QUOTA_NAME: usize = 0;
/** Column index of `quota_key` (pushdown key). */
const QUOTA_KEY: usize = 1;

/** The columns of `system.quota_usage`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new("quota_name", "String", "Name of the active resource quota."),
    SystemColumn::new(
        "quota_key",
        "String",
        "Resolved accounting bucket key (empty for KEYED BY NONE).",
    ),
    SystemColumn::new(
        "start_time",
        "DateTime64(3)",
        "UTC start timestamp of the active quota interval.",
    ),
    SystemColumn::new(
        "end_time",
        "DateTime64(3)",
        "UTC end timestamp when the active quota interval resets.",
    ),
    SystemColumn::new(
        "duration_seconds",
        "UInt64",
        "Configured duration of this quota interval in seconds.",
    ),
    SystemColumn::new(
        "queries",
        "UInt64",
        "Number of queries executed in the current interval.",
    ),
    SystemColumn::new(
        "max_queries",
        "Nullable(UInt64)",
        "Configured query limit for this interval, or NULL when unlimited.",
    ),
    SystemColumn::new(
        "errors",
        "UInt64",
        "Number of failed queries recorded in the current interval.",
    ),
    SystemColumn::new(
        "max_errors",
        "Nullable(UInt64)",
        "Configured error limit for this interval, or NULL when unlimited.",
    ),
    SystemColumn::new(
        "result_rows",
        "UInt64",
        "Total result rows returned in the current interval.",
    ),
    SystemColumn::new(
        "max_result_rows",
        "Nullable(UInt64)",
        "Configured result-row limit for this interval, or NULL when unlimited.",
    ),
    SystemColumn::new(
        "read_rows",
        "UInt64",
        "Total physical source rows read in the current interval.",
    ),
    SystemColumn::new(
        "max_read_rows",
        "Nullable(UInt64)",
        "Configured read-row limit for this interval, or NULL when unlimited.",
    ),
    SystemColumn::new(
        "execution_time_ms",
        "UInt64",
        "Accumulated query execution time in milliseconds during the current interval.",
    ),
    SystemColumn::new(
        "max_execution_time_ms",
        "Nullable(UInt64)",
        "Configured execution-time limit in milliseconds for this interval, or NULL when unlimited.",
    ),
];

/** `system.quota_usage`. */
pub(crate) struct QuotaUsage;

impl SystemTable for QuotaUsage {
    fn name(&self) -> &'static str {
        "quota_usage"
    }

    fn engine(&self) -> &'static str {
        "SystemQuotaUsage"
    }

    fn comment(&self) -> &'static str {
        "Contains live resource quota consumption and limits for active intervals."
    }

    fn columns(&self) -> &'static [SystemColumn] {
        COLUMNS
    }

    fn key_columns(&self) -> &'static [usize] {
        &[QUOTA_NAME, QUOTA_KEY]
    }

    fn objects<'c>(
        &self,
        ctx: &dyn SystemContext<'c>,
        filter: &SystemFilter,
    ) -> Result<Vec<Object<'c>>> {
        Ok(ctx
            .quota_usage()
            .into_iter()
            .filter(|usage| {
                filter.allows(QUOTA_NAME, usage.quota_name.as_bytes())
                    && filter.allows(QUOTA_KEY, usage.quota_key.as_bytes())
            })
            .map(Object::QuotaUsage)
            .collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::QuotaUsage(info) = object else {
            return Ok(());
        };
        out.push(row(info, need));
        Ok(())
    }
}

fn row(info: &SystemQuotaUsage, need: &Need) -> Row {
    let mut row = Cells::new(need);
    row.put(|| string(&info.quota_name))
        .put(|| string(&info.quota_key))
        .put(|| Value::Int64(info.start_time_ms))
        .put(|| Value::Int64(info.end_time_ms))
        .put(|| uint(info.duration_seconds))
        .put(|| uint(info.queries))
        .put(|| nullable(info.max_queries))
        .put(|| uint(info.errors))
        .put(|| nullable(info.max_errors))
        .put(|| uint(info.result_rows))
        .put(|| nullable(info.max_result_rows))
        .put(|| uint(info.read_rows))
        .put(|| nullable(info.max_read_rows))
        .put(|| uint(info.execution_time_ms))
        .put(|| nullable(info.max_execution_time_ms));
    row.finish()
}
