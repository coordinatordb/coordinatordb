/*!
 * The refusal of every write to the `system` database, which is read-only: its tables
 * show the server, and a statement cannot change what they show. Each refusal is
 * `READ_ONLY` (the one cause); naming a
 * system table that does not exist is `UNKNOWN_TABLE`, as anywhere else.
 */

use coordinator_types::{Error, ErrorCode};

use crate::registry::{DATABASE, lookup};

/** A statement that would write a table of the `system` database or into it. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SystemWrite {
    /** `INSERT` (or `REPLACE`). */
    Insert,
    /** `UPDATE`. */
    Update,
    /** `DELETE`. */
    Delete,
    /**
     * `CHANGE TABLE` of the indicated kind (`ADD_COLUMN`, `DROP_COLUMN`,
     * `RENAME_COLUMN`, `MODIFY_COLUMN`, `MODIFY_SETTING`), or `CREATE INDEX` (`ADD_INDEX`).
     */
    Alter(&'static str),
    /** `CHANGE TABLE ... DELETE|UPDATE`. */
    Mutation,
    /** `CHANGE TABLE ... RENAME TO`. */
    Rename,
    /** `OPTIMIZE TABLE`. */
    Optimize,
    /** `CREATE TRIGGER` on a system table. */
    Trigger,
}

/**
 * The error of `write` on the table `name` of the `system` database.
 *
 * # Returns
 *
 * * `UNKNOWN_TABLE` `Unknown table system.<name>` - the database has no table by that name.
 * * Otherwise `READ_ONLY`, with the operation-specific text: `Method write is not supported by
 *   storage SystemTables` (`INSERT`), `Lightweight updates are not supported. Table with
 *   engine SystemTables doesn't support lightweight updates.` (`UPDATE`), `DELETE query
 *   is not supported for table system.table_catalog` (`DELETE`), `Alter of type 'ADD_COLUMN' is
 *   not supported by storage SystemTables` (`CHANGE TABLE`, `CREATE INDEX`), `Method rename is
 *   not supported by storage SystemTables`, `Method optimize is not supported by storage
 *   SystemTables`; and `Database system is read-only`
 *   (`CREATE TRIGGER`).
 *
 * # Examples
 *
 * ```
 * use coordinator_system::{write_refusal, SystemWrite};
 * use coordinator_types::ErrorCode;
 *
 * let e = write_refusal("table_catalog", SystemWrite::Insert);
 * assert_eq!(e.error_code(), ErrorCode::ReadOnly);
 * assert_eq!(e.message(), "Method write is not supported by storage SystemTables");
 * assert_eq!(write_refusal("nope", SystemWrite::Delete).error_code(), ErrorCode::UnknownTable);
 * ```
 */
pub fn write_refusal(name: &str, write: SystemWrite) -> Error {
    let Some(id) = lookup(name) else {
        return Error::new(
            ErrorCode::UnknownTable,
            format!("Unknown table {DATABASE}.{name}"),
        );
    };
    let engine = id.table().engine();
    let message = match write {
        SystemWrite::Insert => format!("Method write is not supported by storage {engine}"),
        SystemWrite::Update => format!(
            "Lightweight updates are not supported. Table with engine {engine} doesn't support lightweight updates."
        ),
        SystemWrite::Delete => format!("DELETE query is not supported for table {DATABASE}.{name}"),
        SystemWrite::Alter(kind) => {
            format!("Alter of type '{kind}' is not supported by storage {engine}")
        }
        SystemWrite::Mutation => format!("Table engine {engine} doesn't support mutations."),
        SystemWrite::Rename => format!("Method rename is not supported by storage {engine}"),
        SystemWrite::Optimize => format!("Method optimize is not supported by storage {engine}"),
        SystemWrite::Trigger => return read_only_database(),
    };
    Error::new(ErrorCode::ReadOnly, message)
}

/**
 * `READ_ONLY` `Database system is read-only`: a statement would create an object in the
 * `system` database, drop one of its tables, or change its header.
 *
 * # Examples
 *
 * ```
 * use coordinator_system::read_only_database;
 *
 * assert_eq!(read_only_database().message(), "Database system is read-only");
 * ```
 */
pub fn read_only_database() -> Error {
    Error::new(
        ErrorCode::ReadOnly,
        format!("Database {DATABASE} is read-only"),
    )
}
