/*!
 * `system.table_changes`: one row per command of every mutation a table remembers, ordered
 * by database, table, then number. A table that applies its mutations
 * before the statement returns (`MemoryStore`) shows none. `block_numbers.partition_id` holds the one
 * partition a table has (`''`) and `partition_block_numbers` the number the mutation took. `was_cancelled` is 0: a killed mutation is
 * forgotten at once, so it has no row.
 */

use coordinator_types::{DatabaseId, Result, Row, Value};

use crate::column::SystemColumn;
use crate::context::{SystemContext, SystemMutation};
use crate::filter::SystemFilter;
use crate::objects::{self, Include, Object};
use crate::table::{Cells, Need, SystemTable};
use crate::values::{flag, int, string, strings, uint};

/** The columns of `system.table_changes`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new(
        "database_name",
        "String",
        "The name of the database to which the mutation was applied.",
    ),
    SystemColumn::new(
        "table_name",
        "String",
        "The name of the table to which the mutation was applied.",
    ),
    SystemColumn::new(
        "mutation_id",
        "String",
        "The mutation ID, corresponding to its file name in the table data directory.",
    ),
    SystemColumn::new(
        "change_command",
        "String",
        "The mutation command string (the part of the query after ALTER TABLE [db.]table).",
    ),
    SystemColumn::new(
        "created_at",
        "DateTime",
        "Date and time when the mutation command was submitted for execution.",
    ),
    SystemColumn::new(
        "completed_at",
        "DateTime",
        "Completion time, or zero while incomplete or unknown. Kept in memory and reset when the table is reloaded.",
    ),
    SystemColumn::new(
        "block_numbers.partition_id",
        "Array(String)",
        "The partition IDs affected by the mutation; the current single partition is represented by an empty string.",
    ),
    SystemColumn::new(
        "partition_block_numbers",
        "Array(Int64)",
        "The block number acquired by the mutation. Parts with an older data version still need to apply it.",
    ),
    SystemColumn::new(
        "processing_part_names",
        "Array(String)",
        "An array of names of data parts that are currently being mutated.",
    ),
    SystemColumn::new(
        "pending_part_names",
        "Array(String)",
        "An array of names of data parts that need to be mutated for the mutation to complete.",
    ),
    SystemColumn::new(
        "pending_part_count",
        "Int64",
        "The number of data parts that still need to apply the mutation.",
    ),
    SystemColumn::new(
        "deferral_reasons",
        "Map(String, String)",
        "A map of part names to reasons why they are postponed.",
    ),
    SystemColumn::new(
        "is_complete",
        "UInt8",
        "The flag whether the mutation is done or not. Possible values: 1 if the mutation is completed, 0 if the mutation is still in process. ",
    ),
    SystemColumn::new(
        "was_cancelled",
        "UInt8",
        "Always zero. Killed mutations are forgotten immediately and have no row in this table.",
    ),
    SystemColumn::new(
        "last_failed_part_name",
        "String",
        "The name of the most recent part that could not be mutated.",
    ),
    SystemColumn::new(
        "last_failed_at",
        "DateTime",
        "The date and time of the most recent part mutation failure.",
    ),
    SystemColumn::new(
        "last_error_message",
        "String",
        "The exception message that caused the most recent part mutation failure.",
    ),
    SystemColumn::new(
        "last_error_name",
        "String",
        "The error code of the exception that caused the most recent part mutation failure.",
    ),
];

/** The position of `database_name`. */
const DATABASE: usize = 0;
/** The position of `table_name`. */
const TABLE: usize = 1;

/** `system.table_changes`. */
pub(crate) struct Mutations;

impl SystemTable for Mutations {
    fn name(&self) -> &'static str {
        "table_changes"
    }

    fn engine(&self) -> &'static str {
        "SystemMutations"
    }

    fn comment(&self) -> &'static str {
        "Contains a list of mutations and their progress. Each mutation command is represented by a single row."
    }

    fn columns(&self) -> &'static [SystemColumn] {
        COLUMNS
    }

    fn key_columns(&self) -> &'static [usize] {
        &[DATABASE, TABLE]
    }

    fn objects<'c>(
        &self,
        ctx: &dyn SystemContext<'c>,
        filter: &SystemFilter,
    ) -> Result<Vec<Object<'c>>> {
        objects::objects(
            ctx,
            filter,
            DATABASE,
            TABLE,
            Include {
                temporary: true,
                views: false,
                system: false,
            },
        )
    }

    fn rows<'c>(
        &self,
        ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::Table { database, def } = object else {
            return Ok(());
        };
        let db = database.db().unwrap_or(DatabaseId::DEFAULT);
        for mutation in ctx.mutations(db, def)? {
            out.push(mutation_row(database.name(), &def.name, &mutation, need));
        }
        Ok(())
    }
}

/** The row of the command `mutation` of table `table` of database `database`. */
fn mutation_row(database: &str, table: &str, mutation: &SystemMutation, need: &Need) -> Row {
    let mut row = Cells::new(need);
    row.put(|| string(database))
        .put(|| string(table))
        .put(|| string(&mutation.mutation_id))
        .put(|| string(&mutation.command))
        .put(|| uint(mutation.create_time))
        .put(|| uint(mutation.finish_time))
        .put(|| strings([""]))
        .put(|| Value::Array(Box::new([int(mutation.version)])))
        .put(|| strings(mutation.parts_in_progress.iter().map(String::as_str)))
        .put(|| strings(mutation.parts_to_do.iter().map(String::as_str)))
        .put(|| int(mutation.parts_to_do.len() as u64))
        .put(|| {
            let entries = mutation
                .postpone_reasons
                .iter()
                .map(|(part, reason)| (string(part), string(reason)));
            Value::Map(entries.collect())
        })
        .put(|| flag(mutation.is_done))
        .put(|| flag(false))
        .put(|| string(&mutation.latest_failed_part))
        .put(|| uint(mutation.latest_fail_time))
        .put(|| string(&mutation.latest_fail_reason))
        .put(|| string(&mutation.latest_fail_code));
    row.finish()
}
