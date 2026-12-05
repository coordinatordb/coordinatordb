/*! `system.errors`: the process-local counters and latest details of constructed errors. */

use coordinator_types::{Result, Row, SystemError, Value, resolve_error_trace};

use crate::column::{SystemColumn, column_position};
use crate::context::SystemContext;
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{flag, string, strings, uint};

/** The columns of `system.errors`, in the engine's order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new(
        "error_name",
        "String",
        "Name of the error (errorCodeToName).",
    ),
    SystemColumn::new("error_code", "Int32", "Code number of the error."),
    SystemColumn::new(
        "occurrences",
        "UInt64",
        "The number of times this error happened.",
    ),
    SystemColumn::new(
        "last_seen_at",
        "DateTime",
        "The time when the last error happened.",
    ),
    SystemColumn::new("last_message", "String", "Message for the last error."),
    SystemColumn::new(
        "last_message_template",
        "String",
        "Format string for the last error; empty because CoordinatorDB stores formatted messages.",
    ),
    SystemColumn::new(
        "stack_addresses",
        "Array(UInt64)",
        "Native instruction addresses in the stack trace of the last error.",
    ),
    SystemColumn::new(
        "is_remote_error",
        "UInt8",
        "Remote exception received during a distributed query rather than a local exception.",
    ),
    SystemColumn::new(
        "query_id",
        "String",
        "Id of the query that caused the error, if available.",
    ),
    SystemColumn::new(
        "stack_symbols",
        "Array(LowCardinality(String))",
        "Demangled symbol names corresponding to stack_addresses, when available.",
    ),
    SystemColumn::new(
        "stack_locations",
        "Array(LowCardinality(String))",
        "File names with line numbers corresponding to stack_addresses, when debug info is available.",
    ),
];

/** The error-name column a query can narrow the snapshot by. */
const NAME: usize = column_position(COLUMNS, "error_name");
/** The columns that require native symbol resolution. */
const SYMBOLS: usize = column_position(COLUMNS, "stack_symbols");
const LINES: usize = column_position(COLUMNS, "stack_locations");

/** `system.errors`. */
pub(crate) struct Errors;

impl SystemTable for Errors {
    fn name(&self) -> &'static str {
        "errors"
    }

    fn engine(&self) -> &'static str {
        "SystemErrors"
    }

    fn comment(&self) -> &'static str {
        "Contains error codes with the number of times they have been triggered."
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
            .errors(filter.names(NAME))
            .into_iter()
            .map(Object::Error)
            .collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::Error(error) = object else {
            return Ok(());
        };
        out.push(row(error, need));
        Ok(())
    }
}

/** Materialize one snapshot row, resolving its trace only for a requested diagnostic column. */
fn row(error: &SystemError, need: &Need) -> Row {
    row_with(error, need, resolve_error_trace)
}

/** The row builder with trace resolution isolated for deterministic projection tests. */
fn row_with(
    error: &SystemError,
    need: &Need,
    resolve: impl FnOnce(&[u64]) -> (Vec<String>, Vec<String>),
) -> Row {
    let resolved = need
        .any(&[SYMBOLS, LINES])
        .then(|| resolve(&error.last_error_trace));
    let mut row = Cells::new(need);
    row.put(|| string(error.code.name()))
        .put(|| Value::Int64(i64::from(error.code.number())))
        .put(|| uint(error.value))
        .put(|| uint(error.last_error_time))
        .put(|| string(&error.last_error_message))
        .put(|| string(""))
        .put(|| {
            Value::Array(
                error
                    .last_error_trace
                    .iter()
                    .copied()
                    .map(Value::UInt64)
                    .collect(),
            )
        })
        .put(|| flag(error.remote))
        .put(|| string(&error.query_id))
        .put(|| {
            resolved.as_ref().map_or_else(
                || Value::Array(Box::new([])),
                |(symbols, _)| strings(symbols.iter().map(String::as_str)),
            )
        })
        .put(|| {
            resolved.as_ref().map_or_else(
                || Value::Array(Box::new([])),
                |(_, lines)| strings(lines.iter().map(String::as_str)),
            )
        });
    row.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_types::ErrorCode;

    /** One error whose nonempty trace requires no platform support in these tests. */
    fn error() -> SystemError {
        SystemError {
            code: ErrorCode::UnknownTable,
            value: 1,
            last_error_time: 100,
            last_error_message: "Unknown table t".into(),
            last_error_trace: vec![1].into(),
            remote: false,
            query_id: "query".into(),
        }
    }

    #[test]
    fn unread_trace_columns_do_not_resolve() {
        let need = Need::new(COLUMNS, Some(&[NAME]));
        let row = row_with(&error(), &need, |_| panic!("unread trace was resolved"));
        assert_eq!(row[NAME], Value::string("UNKNOWN_TABLE"));
        assert_eq!(row[SYMBOLS], Value::Null);
        assert_eq!(row[LINES], Value::Null);
    }

    #[test]
    fn requested_trace_columns_use_their_independent_resolution_results() {
        let need = Need::new(COLUMNS, Some(&[SYMBOLS, LINES]));
        let row = row_with(&error(), &need, |_| {
            (vec!["resolved_symbol".to_owned()], Vec::new())
        });
        assert_eq!(
            row[SYMBOLS],
            Value::Array(Box::new([Value::string("resolved_symbol")]))
        );
        assert_eq!(row[LINES], Value::Array(Box::new([])));
    }
}
