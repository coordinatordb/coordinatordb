/*!
 * AST types for online SQL backup and restore statements:
 * `BACKUP`, `RESTORE`, and `KILL BACKUP`.
 */

use std::fmt;

use crate::ast_ddl::{PartitionTarget, Setting};
use crate::ast_stmt::QualifiedName;
use crate::format::quote_string;

/** Logical scope selected by a `BACKUP` statement. */
#[derive(Debug, Clone, PartialEq)]
pub enum BackupTarget {
    /** `BACKUP TABLE [db.]table [PARTITION <expr> | PARTITION ID '<id>']`. */
    Table {
        /** Source table name (unqualified names resolve in the session database). */
        name: QualifiedName,
        /** Optional partition filter (`PARTITION <expr>` or `PARTITION ID '<id>'`). */
        partition: Option<Box<PartitionTarget>>,
    },
    /** `BACKUP DATABASE <db>`. */
    Database {
        /** Source database name. */
        name: String,
    },
    /** `BACKUP ALL` — all user databases and global catalog objects. */
    All,
}

/** Logical scope and optional target rename selected by a `RESTORE` statement. */
#[derive(Debug, Clone, PartialEq)]
pub enum RestoreTarget {
    /** `RESTORE TABLE [db.]table [AS [target_db.]target_table] [PARTITION ...]`. */
    Table {
        /** Source table name recorded in the backup manifest. */
        name: QualifiedName,
        /** Optional target table rename (`AS [target_db.]target_table`). */
        target: Option<QualifiedName>,
        /** Optional partition filter (`PARTITION <expr>` or `PARTITION ID '<id>'`). */
        partition: Option<Box<PartitionTarget>>,
    },
    /** `RESTORE DATABASE <db> [AS <target_db>]`. */
    Database {
        /** Source database name recorded in the backup manifest. */
        name: String,
        /** Optional target database rename (`AS <target_db>`). */
        target: Option<String>,
    },
    /** `RESTORE ALL` — all user databases and global catalog objects from the backup. */
    All,
}

/**
 * Storage backend specifier used by `BACKUP ... TO` and `RESTORE ... FROM`.
 *
 * Inline credential fields (`access_key`, `secret_key`, `session_token`) are always
 * masked by [`fmt::Debug`] and omitted by [`Self::display_redacted`] so secrets never
 * leak into logs, error messages, or `system.backups`.
 *
 * # Examples
 *
 * ```
 * use coordinator_sql::BackupDestination;
 *
 * let dest = BackupDestination::S3Inline {
 *     url: "s3://my-bucket/backups/daily".to_string(),
 *     access_key: Some("AKIAEXAMPLE".to_string()),
 *     secret_key: Some("super-secret".to_string()),
 *     session_token: None,
 * };
 * assert_eq!(dest.display_redacted(), "S3('s3://my-bucket/backups/daily')");
 * assert!(!format!("{dest:?}").contains("super-secret"));
 * ```
 */
#[derive(Clone, PartialEq, Eq)]
pub enum BackupDestination {
    /** Local filesystem directory path: `File('<path>')`. */
    File { path: String },
    /** Configured local disk and relative subpath: `Disk('<disk>', '<subpath>')`. */
    Disk { disk: String, subpath: String },
    /** Named `<connections>` AWS S3 / S3-compatible destination: `S3('<connection>', '<prefix>')`. */
    S3Named { connection: String, prefix: String },
    /** Inline AWS S3 / S3-compatible destination: `S3('<url>' [, '<ak>', '<sk>' [, '<token>']])`. */
    S3Inline {
        url: String,
        access_key: Option<String>,
        secret_key: Option<String>,
        session_token: Option<String>,
    },
    /** Named `<connections>` Cloudflare R2 destination: `R2('<connection>', '<prefix>')`. */
    R2Named { connection: String, prefix: String },
    /** Inline Cloudflare R2 destination: `R2('<url>' [, '<ak>', '<sk>' [, '<token>']])`. */
    R2Inline {
        url: String,
        access_key: Option<String>,
        secret_key: Option<String>,
        session_token: Option<String>,
    },
}

impl BackupDestination {
    /**
     * Format this destination without any inline credentials for safe display in
     * `system.backups.destination`, query results, and diagnostic messages.
     *
     * # Returns
     *
     * Canonical destination text with inline `access_key`, `secret_key`, and
     * `session_token` completely omitted.
     */
    pub fn display_redacted(&self) -> String {
        match self {
            Self::File { path } => format!("File({})", quote_string(path.as_bytes())),
            Self::Disk { disk, subpath } => format!(
                "Disk({}, {})",
                quote_string(disk.as_bytes()),
                quote_string(subpath.as_bytes())
            ),
            Self::S3Named { connection, prefix } => format!(
                "S3({}, {})",
                quote_string(connection.as_bytes()),
                quote_string(prefix.as_bytes())
            ),
            Self::S3Inline { url, .. } => format!("S3({})", quote_string(url.as_bytes())),
            Self::R2Named { connection, prefix } => format!(
                "R2({}, {})",
                quote_string(connection.as_bytes()),
                quote_string(prefix.as_bytes())
            ),
            Self::R2Inline { url, .. } => format!("R2({})", quote_string(url.as_bytes())),
        }
    }
}

impl fmt::Debug for BackupDestination {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::File { path } => f.debug_struct("File").field("path", path).finish(),
            Self::Disk { disk, subpath } => f
                .debug_struct("Disk")
                .field("disk", disk)
                .field("subpath", subpath)
                .finish(),
            Self::S3Named { connection, prefix } => f
                .debug_struct("S3Named")
                .field("connection", connection)
                .field("prefix", prefix)
                .finish(),
            Self::S3Inline {
                url,
                access_key,
                secret_key,
                session_token,
            } => f
                .debug_struct("S3Inline")
                .field("url", url)
                .field("access_key", &access_key.as_ref().map(|_| "<redacted>"))
                .field("secret_key", &secret_key.as_ref().map(|_| "<redacted>"))
                .field(
                    "session_token",
                    &session_token.as_ref().map(|_| "<redacted>"),
                )
                .finish(),
            Self::R2Named { connection, prefix } => f
                .debug_struct("R2Named")
                .field("connection", connection)
                .field("prefix", prefix)
                .finish(),
            Self::R2Inline {
                url,
                access_key,
                secret_key,
                session_token,
            } => f
                .debug_struct("R2Inline")
                .field("url", url)
                .field("access_key", &access_key.as_ref().map(|_| "<redacted>"))
                .field("secret_key", &secret_key.as_ref().map(|_| "<redacted>"))
                .field(
                    "session_token",
                    &session_token.as_ref().map(|_| "<redacted>"),
                )
                .finish(),
        }
    }
}

/** Parsed `BACKUP <target> TO <destination> [SETTINGS ...]` statement. */
#[derive(Debug, Clone, PartialEq)]
pub struct BackupStatement {
    /** Logical scope (table, database, or all user objects). */
    pub target: BackupTarget,
    /** Output destination backend (`File`, `Disk`, `S3`, or `R2`). */
    pub destination: BackupDestination,
    /** Optional `SETTINGS` overrides (`async`, `id`, `base_backup`, `max_bandwidth`, ...). */
    pub settings: Vec<Setting>,
}

/** Parsed `RESTORE <target> FROM <destination> [SETTINGS ...]` statement. */
#[derive(Debug, Clone, PartialEq)]
pub struct RestoreStatement {
    /** Logical scope and optional target rename. */
    pub target: RestoreTarget,
    /** Input destination backend (`File`, `Disk`, `S3`, or `R2`). */
    pub destination: BackupDestination,
    /** Optional `SETTINGS` overrides (`mode`, `allow_non_empty_tables`, `structure_only`, ...). */
    pub settings: Vec<Setting>,
}
