/*!
 * `system.backups`: live running online backup/restore jobs and bounded completion history.
 */

use coordinator_types::{Result, Row, Value};

use crate::column::SystemColumn;
use crate::context::{SystemBackup, SystemContext};
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{flag, nullable_string, string, uint};

/** Column index of `id` (primary lookup key for pushdown filters). */
const ID: usize = 0;

/** The columns of `system.backups`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new("id", "String", "Unique backup or restore job identifier."),
    SystemColumn::new(
        "operation",
        "LowCardinality(String)",
        "Operation kind: BACKUP or RESTORE.",
    ),
    SystemColumn::new(
        "status",
        "LowCardinality(String)",
        "Explicit job state: queued, running, cancelling, completed, cancelled, or failed.",
    ),
    SystemColumn::new(
        "target_scope",
        "String",
        "Logical scope description (e.g. TABLE default.t, DATABASE db, or ALL).",
    ),
    SystemColumn::new(
        "destination",
        "String",
        "Redacted backup/restore destination without inline credentials.",
    ),
    SystemColumn::new(
        "started_at",
        "DateTime64(3)",
        "UTC wall-clock timestamp (milliseconds) when the job started.",
    ),
    SystemColumn::new(
        "finished_at",
        "Nullable(DateTime64(3))",
        "UTC wall-clock timestamp (milliseconds) when the job finished, or NULL while active.",
    ),
    SystemColumn::new(
        "files_total",
        "UInt64",
        "Total number of planned files for this job.",
    ),
    SystemColumn::new(
        "files_copied",
        "UInt64",
        "Number of files physically copied or transferred so far.",
    ),
    SystemColumn::new(
        "files_reused",
        "UInt64",
        "Number of files reused from a base backup via hardlink or reference.",
    ),
    SystemColumn::new(
        "bytes_total",
        "UInt64",
        "Total planned payload size in bytes.",
    ),
    SystemColumn::new(
        "bytes_written",
        "UInt64",
        "Number of bytes written or transferred so far.",
    ),
    SystemColumn::new(
        "pinned_bytes",
        "UInt64",
        "Bytes currently held by active table snapshot pins (drops to 0 as tables finish).",
    ),
    SystemColumn::new(
        "progress_pct",
        "Float64",
        "Completion progress percentage in 0.0..=100.0.",
    ),
    SystemColumn::new(
        "base_backup",
        "Nullable(String)",
        "Redacted base backup location for incremental backups, or NULL.",
    ),
    SystemColumn::new(
        "error_code",
        "UInt16",
        "Numeric ErrorCode if failed or cancelled, otherwise 0.",
    ),
    SystemColumn::new(
        "error_message",
        "String",
        "Error message if failed or cancelled, otherwise empty string.",
    ),
    SystemColumn::new(
        "user_name",
        "String",
        "Authenticated user that initiated the job.",
    ),
    SystemColumn::new(
        "is_cluster",
        "Bool",
        "True for coordinator-level distributed cluster jobs, false for single-node jobs.",
    ),
];

/** `system.backups`. */
pub(crate) struct Backups;

impl SystemTable for Backups {
    fn name(&self) -> &'static str {
        "backups"
    }

    fn engine(&self) -> &'static str {
        "SystemBackups"
    }

    fn comment(&self) -> &'static str {
        "Contains live online backup/restore jobs and recent completion history."
    }

    fn columns(&self) -> &'static [SystemColumn] {
        COLUMNS
    }

    fn key_columns(&self) -> &'static [usize] {
        &[ID]
    }

    fn objects<'c>(
        &self,
        ctx: &dyn SystemContext<'c>,
        filter: &SystemFilter,
    ) -> Result<Vec<Object<'c>>> {
        Ok(ctx
            .backups()
            .into_iter()
            .filter(|job| filter.allows(ID, job.id.as_bytes()))
            .map(Object::Backup)
            .collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::Backup(info) = object else {
            return Ok(());
        };
        out.push(row(info, need));
        Ok(())
    }
}

fn row(info: &SystemBackup, need: &Need) -> Row {
    let mut row = Cells::new(need);
    row.put(|| string(&info.id))
        .put(|| string(&info.operation))
        .put(|| string(&info.status))
        .put(|| string(&info.target_scope))
        .put(|| string(&info.destination))
        .put(|| Value::Int64(info.started_at_ms))
        .put(|| info.finished_at_ms.map_or(Value::Null, Value::Int64))
        .put(|| uint(info.files_total))
        .put(|| uint(info.files_copied))
        .put(|| uint(info.files_reused))
        .put(|| uint(info.bytes_total))
        .put(|| uint(info.bytes_written))
        .put(|| uint(info.pinned_bytes))
        .put(|| Value::Float64(info.progress_pct))
        .put(|| nullable_string(info.base_backup.as_deref()))
        .put(|| uint(u64::from(info.error_code)))
        .put(|| string(&info.error_message))
        .put(|| string(&info.user_name))
        .put(|| flag(info.is_cluster));
    row.finish()
}
