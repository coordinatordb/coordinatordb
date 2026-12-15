/*! External S3 and Cloudflare R2 connections declared under `<connections>` in `config.xml`. */

use coordinator_types::{Result, Row, Value};

use crate::column::{SystemColumn, column_position};
use crate::context::SystemContext;
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{flag, string};

/** The columns of `system.storage_connections` (secrets are never exposed). */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new(
        "connection_name",
        "String",
        "Unique connection name referenced by s3() / r2() table functions.",
    ),
    SystemColumn::new(
        "store_kind",
        "String",
        "Object storage provider kind ('s3' or 'r2').",
    ),
    SystemColumn::new("bucket", "String", "Target bucket name."),
    SystemColumn::new(
        "prefix",
        "String",
        "Optional normalized key prefix inside the bucket.",
    ),
    SystemColumn::new(
        "endpoint",
        "String",
        "Configured or resolved object storage endpoint URL.",
    ),
    SystemColumn::new(
        "region",
        "String",
        "AWS region or 'auto' for Cloudflare R2.",
    ),
    SystemColumn::new(
        "account_id",
        "String",
        "Cloudflare account identifier (empty for S3 connections).",
    ),
    SystemColumn::new(
        "jurisdiction",
        "String",
        "Cloudflare R2 jurisdiction ('default', 'eu', 'fedramp', or empty for S3).",
    ),
    SystemColumn::new(
        "auth_mode",
        "String",
        "Authentication source ('env', 'static', or 'anonymous'); credentials are never shown.",
    ),
    SystemColumn::new(
        "read_only",
        "UInt8",
        "Flag indicating whether INSERT INTO FUNCTION writes are rejected for this connection.",
    ),
    SystemColumn::new(
        "multipart_chunk_size",
        "UInt64",
        "Uniform multipart upload part size in bytes.",
    ),
    SystemColumn::new(
        "max_concurrency",
        "UInt64",
        "Maximum concurrent remote operations for this connection.",
    ),
    SystemColumn::new(
        "request_timeout_ms",
        "UInt64",
        "Per-request HTTP timeout in milliseconds.",
    ),
    SystemColumn::new(
        "max_retries",
        "UInt64",
        "Maximum transient error retry attempts.",
    ),
];

const NAME: usize = column_position(COLUMNS, "connection_name");

/** `system.storage_connections`. */
pub(crate) struct StorageConnections;

impl SystemTable for StorageConnections {
    fn name(&self) -> &'static str {
        "storage_connections"
    }

    fn engine(&self) -> &'static str {
        "SystemStorageConnections"
    }

    fn comment(&self) -> &'static str {
        "Contains non-secret metadata for external S3 and Cloudflare R2 connections declared in config.xml."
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
            .storage_connections()
            .into_iter()
            .filter(|conn| filter.allows(NAME, conn.connection_name.as_bytes()))
            .map(Object::StorageConnection)
            .collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::StorageConnection(conn) = object else {
            return Ok(());
        };
        let mut row = Cells::new(need);
        row.put(|| string(&conn.connection_name))
            .put(|| string(&conn.store_kind))
            .put(|| string(&conn.bucket))
            .put(|| string(&conn.prefix))
            .put(|| string(&conn.endpoint))
            .put(|| string(&conn.region))
            .put(|| string(&conn.account_id))
            .put(|| string(&conn.jurisdiction))
            .put(|| string(&conn.auth_mode))
            .put(|| flag(conn.read_only))
            .put(|| Value::UInt64(conn.multipart_chunk_size))
            .put(|| Value::UInt64(conn.max_concurrency as u64))
            .put(|| Value::UInt64(conn.request_timeout_ms))
            .put(|| Value::UInt64(conn.max_retries as u64));
        out.push(row.finish());
        Ok(())
    }
}
