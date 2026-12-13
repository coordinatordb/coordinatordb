/*!
 * `system.sequences`: one row per persistent or session-temporary sequence visible in the
 * statement's catalog snapshot, including sequences owned by identity/auto-increment columns.
 */

use coordinator_types::{Result, Row, Value};

use crate::column::SystemColumn;
use crate::context::{SystemContext, SystemSequence};
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{flag, string, uint};

/** The columns of `system.sequences`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new(
        "database_name",
        "String",
        "Database holding the sequence; empty for session-scoped temporary sequences.",
    ),
    SystemColumn::new("sequence_name", "String", "Name of the sequence."),
    SystemColumn::new("uuid", "UUID", "Stable UUID identifying the sequence."),
    SystemColumn::new(
        "is_session_scoped",
        "UInt8",
        "1 for a TEMPORARY sequence scoped to the current session, 0 for a persistent sequence.",
    ),
    SystemColumn::new(
        "data_type",
        "LowCardinality(String)",
        "Integer type produced by the sequence (Int16, Int32, Int64, or UInt64).",
    ),
    SystemColumn::new(
        "start_value",
        "Int128",
        "Initial value configured for the sequence.",
    ),
    SystemColumn::new(
        "min_value",
        "Int128",
        "Minimum value allowed for the sequence.",
    ),
    SystemColumn::new(
        "max_value",
        "Int128",
        "Maximum value allowed for the sequence.",
    ),
    SystemColumn::new(
        "increment_by",
        "Int128",
        "Step added on each nextval() call (positive for ascending, negative for descending).",
    ),
    SystemColumn::new(
        "cache_size",
        "UInt64",
        "Number of values preallocated per durable checkpoint.",
    ),
    SystemColumn::new(
        "cycle",
        "UInt8",
        "1 if the sequence wraps around at its bound, 0 if it raises SEQUENCE_EXHAUSTED.",
    ),
    SystemColumn::new(
        "last_value",
        "Nullable(Int128)",
        "Most recently allocated value, or NULL before the first call or after RESTART.",
    ),
    SystemColumn::new(
        "is_called",
        "UInt8",
        "1 if nextval() will advance from last_value, 0 if the next call returns start_value/last_value.",
    ),
    SystemColumn::new(
        "owned_by_table",
        "String",
        "Name of the table owning this sequence (for identity/auto-increment columns), or empty.",
    ),
    SystemColumn::new(
        "owned_by_column",
        "String",
        "Name of the column owning this sequence, or empty for standalone sequences.",
    ),
    SystemColumn::new(
        "create_statement",
        "String",
        "Canonical CREATE SEQUENCE statement defining this sequence.",
    ),
];

/** `system.sequences`. */
pub(crate) struct Sequences;

impl SystemTable for Sequences {
    fn name(&self) -> &'static str {
        "sequences"
    }

    fn engine(&self) -> &'static str {
        "SystemSequences"
    }

    fn comment(&self) -> &'static str {
        "Contains persistent and session-scoped sequences and their current state."
    }

    fn columns(&self) -> &'static [SystemColumn] {
        COLUMNS
    }

    fn key_columns(&self) -> &'static [usize] {
        &[0, 1]
    }

    fn objects<'c>(
        &self,
        ctx: &dyn SystemContext<'c>,
        filter: &SystemFilter,
    ) -> Result<Vec<Object<'c>>> {
        let mut list: Vec<SystemSequence> = ctx
            .sequences()?
            .into_iter()
            .filter(|seq| {
                filter.allows(0, seq.database_name.as_bytes())
                    && filter.allows(1, seq.sequence_name.as_bytes())
            })
            .collect();
        list.sort_by(|a, b| {
            a.database_name
                .as_bytes()
                .cmp(b.database_name.as_bytes())
                .then_with(|| a.sequence_name.as_bytes().cmp(b.sequence_name.as_bytes()))
        });
        Ok(list.into_iter().map(Object::Sequence).collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::Sequence(seq) = object else {
            return Ok(());
        };
        out.push(row(seq, need));
        Ok(())
    }
}

/** Materialize one sequence row from the statement snapshot. */
fn row(seq: &SystemSequence, need: &Need) -> Row {
    let mut row = Cells::new(need);
    row.put(|| string(&seq.database_name))
        .put(|| string(&seq.sequence_name))
        .put(|| Value::from_u128(seq.uuid))
        .put(|| flag(seq.is_session_scoped))
        .put(|| string(&seq.data_type))
        .put(|| Value::from_i128(seq.start_value))
        .put(|| Value::from_i128(seq.min_value))
        .put(|| Value::from_i128(seq.max_value))
        .put(|| Value::from_i128(seq.increment_by))
        .put(|| uint(seq.cache_size))
        .put(|| flag(seq.cycle))
        .put(|| seq.last_value.map_or(Value::Null, Value::from_i128))
        .put(|| flag(seq.is_called))
        .put(|| string(&seq.owned_by_table))
        .put(|| string(&seq.owned_by_column))
        .put(|| string(&seq.create_statement));
    row.finish()
}
