/*! Disks configured for the server and their current file-system capacity. */

use coordinator_types::{Result, Row, Value};

use crate::column::{SystemColumn, column_position};
use crate::context::SystemContext;
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{flag, string};

/** Bytes in one decimal gigabyte. */
const BYTES_PER_GB: f64 = 1_000_000_000.0;

/** The columns of `system.storage_targets`, with capacities in decimal gigabytes. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new(
        "disk_name",
        "String",
        "Name of a disk in the server configuration.",
    ),
    SystemColumn::new(
        "root_path",
        "String",
        "Path to the mount point in the file system.",
    ),
    SystemColumn::new(
        "free_gb",
        "Float64",
        "Free space on disk in decimal gigabytes.",
    ),
    SystemColumn::new(
        "capacity_gb",
        "Float64",
        "Disk volume in decimal gigabytes.",
    ),
    SystemColumn::new(
        "available_gb",
        "Float64",
        "Free space which is not taken by reservations, in decimal gigabytes (free_gb minus the size of reservations taken by merges, inserts, and other disk write operations currently running).",
    ),
    SystemColumn::new(
        "min_free_gb",
        "Float64",
        "Amount of disk space that should stay free on disk, in decimal gigabytes.",
    ),
    SystemColumn::new(
        "disk_type",
        "String",
        "The disk type which tells where this disk stores the data - RAM, local drive or remote storage.",
    ),
    SystemColumn::new(
        "object_store_kind",
        "String",
        "Type of object storage if disk type is object_storage",
    ),
    SystemColumn::new(
        "metadata_store_kind",
        "String",
        "Type of metadata storage if disk type is object_storage",
    ),
    SystemColumn::new(
        "encrypts_data",
        "UInt8",
        "Flag which shows whether this disk encrypts the underlying data.",
    ),
    SystemColumn::new(
        "read_only",
        "UInt8",
        "Flag which indicates that you can only perform read operations with this disk.",
    ),
    SystemColumn::new(
        "write_once",
        "UInt8",
        "Flag which indicates if this disk is write-once. Which means that it does support BACKUP to this disk, but does not support INSERT into MergeTree table on this disk.",
    ),
    SystemColumn::new(
        "uses_network",
        "UInt8",
        "Flag which indicated what operations with this disk involve network interaction.",
    ),
    SystemColumn::new(
        "has_failed",
        "UInt8",
        "Flag which indicates if this disk is broken. Broken disks will have 0 space and cannot be used.",
    ),
    SystemColumn::new(
        "cache_directory",
        "String",
        "The path to the cache directory on local drive in case when the disk supports caching.",
    ),
];

/** The column the rows are narrowed by. */
const NAME: usize = column_position(COLUMNS, "disk_name");

/** `system.storage_targets`. */
pub(crate) struct Disks;

impl SystemTable for Disks {
    fn name(&self) -> &'static str {
        "storage_targets"
    }

    fn engine(&self) -> &'static str {
        "SystemDisks"
    }

    fn comment(&self) -> &'static str {
        "Contains information about disks defined in the server configuration."
    }

    fn columns(&self) -> &'static [SystemColumn] {
        COLUMNS
    }

    fn key_columns(&self) -> &'static [usize] {
        &[NAME]
    }

    fn objects<'c>(
        &self,
        ctx: &dyn SystemContext<'c>,
        filter: &SystemFilter,
    ) -> Result<Vec<Object<'c>>> {
        Ok(ctx
            .disks()?
            .into_iter()
            .filter(|disk| filter.allows(NAME, disk.name.as_bytes()))
            .map(Object::Disk)
            .collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::Disk(disk) = object else {
            return Ok(());
        };
        let mut row = Cells::new(need);
        row.put(|| string(&disk.name))
            .put(|| string(&disk.path))
            .put(|| Value::Float64(disk.free_space as f64 / BYTES_PER_GB))
            .put(|| Value::Float64(disk.total_space as f64 / BYTES_PER_GB))
            // Disk writes do not reserve space separately yet, so nothing is subtracted.
            .put(|| Value::Float64(disk.free_space as f64 / BYTES_PER_GB))
            .put(|| Value::Float64(0.0))
            .put(|| string(&disk.disk_type))
            .put(|| string(&disk.object_store_kind))
            .put(|| string(&disk.metadata_store_kind))
            .put(|| flag(disk.encrypts_data))
            .put(|| flag(disk.read_only))
            .put(|| flag(disk.write_once))
            .put(|| flag(disk.uses_network))
            .put(|| flag(disk.has_failed))
            .put(|| string(&disk.cache_directory));
        out.push(row.finish());
        Ok(())
    }
}
