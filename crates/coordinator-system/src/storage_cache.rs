/*! Live local block cache and remote object-storage I/O counters (`system.storage_cache`). */

use coordinator_types::{Result, Row, Value};

use crate::column::{SystemColumn, column_position};
use crate::context::SystemContext;
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::string;

/** The columns of `system.storage_cache`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new("disk_name", "String", "Name of the object storage disk."),
    SystemColumn::new(
        "cache_directory",
        "String",
        "Local filesystem directory storing cached aligned blocks.",
    ),
    SystemColumn::new(
        "max_bytes",
        "UInt64",
        "Configured local disk cache budget in bytes.",
    ),
    SystemColumn::new(
        "used_bytes",
        "UInt64",
        "Current local disk bytes occupied by cached blocks.",
    ),
    SystemColumn::new(
        "entries",
        "UInt64",
        "Number of cached aligned blocks currently stored.",
    ),
    SystemColumn::new(
        "hits",
        "UInt64",
        "Number of block reads served directly from local cache.",
    ),
    SystemColumn::new(
        "misses",
        "UInt64",
        "Number of block reads that missed local cache and fetched remotely.",
    ),
    SystemColumn::new(
        "evictions",
        "UInt64",
        "Number of cached blocks evicted by LRU.",
    ),
    SystemColumn::new(
        "remote_get_requests",
        "UInt64",
        "Total remote GET/Range GET requests issued to object storage.",
    ),
    SystemColumn::new(
        "remote_get_bytes",
        "UInt64",
        "Total bytes downloaded from remote object storage.",
    ),
    SystemColumn::new(
        "remote_put_requests",
        "UInt64",
        "Total remote PUT / multipart upload requests issued to object storage.",
    ),
    SystemColumn::new(
        "remote_put_bytes",
        "UInt64",
        "Total bytes uploaded to remote object storage.",
    ),
    SystemColumn::new(
        "remote_delete_requests",
        "UInt64",
        "Total remote objects deleted by garbage collection.",
    ),
    SystemColumn::new(
        "single_flight_dedups",
        "UInt64",
        "Number of concurrent cache misses deduplicated via single-flight coalescing.",
    ),
];

const DISK_NAME: usize = column_position(COLUMNS, "disk_name");

/** `system.storage_cache`. */
pub(crate) struct StorageCache;

impl SystemTable for StorageCache {
    fn name(&self) -> &'static str {
        "storage_cache"
    }

    fn engine(&self) -> &'static str {
        "SystemStorageCache"
    }

    fn comment(&self) -> &'static str {
        "Live metrics for local object-storage block caches and remote S3/R2 I/O counters."
    }

    fn columns(&self) -> &'static [SystemColumn] {
        COLUMNS
    }

    fn key_columns(&self) -> &'static [usize] {
        &[DISK_NAME]
    }

    fn objects<'c>(
        &self,
        ctx: &dyn SystemContext<'c>,
        filter: &SystemFilter,
    ) -> Result<Vec<Object<'c>>> {
        Ok(ctx
            .storage_caches()?
            .into_iter()
            .filter(|entry| filter.allows(DISK_NAME, entry.disk_name.as_bytes()))
            .map(Object::StorageCache)
            .collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::StorageCache(cache) = object else {
            return Ok(());
        };
        let mut row = Cells::new(need);
        row.put(|| string(&cache.disk_name))
            .put(|| string(&cache.cache_directory))
            .put(|| Value::UInt64(cache.max_bytes))
            .put(|| Value::UInt64(cache.used_bytes))
            .put(|| Value::UInt64(cache.entries))
            .put(|| Value::UInt64(cache.hits))
            .put(|| Value::UInt64(cache.misses))
            .put(|| Value::UInt64(cache.evictions))
            .put(|| Value::UInt64(cache.remote_get_requests))
            .put(|| Value::UInt64(cache.remote_get_bytes))
            .put(|| Value::UInt64(cache.remote_put_requests))
            .put(|| Value::UInt64(cache.remote_put_bytes))
            .put(|| Value::UInt64(cache.remote_delete_requests))
            .put(|| Value::UInt64(cache.single_flight_dedups));
        out.push(row.finish());
        Ok(())
    }
}
