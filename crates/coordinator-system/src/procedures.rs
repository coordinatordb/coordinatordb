/*!
 * `system.procedures`: one row per persistent stored procedure visible in
 * the statement's catalog snapshot.
 */

use coordinator_types::{Result, Row, Value};

use crate::column::SystemColumn;
use crate::context::{SystemContext, SystemProcedure};
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::string;

/** The columns of `system.procedures`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new(
        "database_name",
        "String",
        "Database holding the stored procedure.",
    ),
    SystemColumn::new("procedure_name", "String", "Name of the stored procedure."),
    SystemColumn::new("uuid", "UUID", "Stable UUID identifying the procedure."),
    SystemColumn::new(
        "parameters",
        "String",
        "Formatted parameter signature list (e.g. IN a Int64, OUT res Int64).",
    ),
    SystemColumn::new(
        "parameter_count",
        "UInt32",
        "Number of declared parameters.",
    ),
    SystemColumn::new(
        "create_statement",
        "String",
        "Canonical CREATE PROCEDURE statement defining this procedure.",
    ),
];

/** `system.procedures`. */
pub(crate) struct Procedures;

impl SystemTable for Procedures {
    fn name(&self) -> &'static str {
        "procedures"
    }

    fn engine(&self) -> &'static str {
        "SystemProcedures"
    }

    fn comment(&self) -> &'static str {
        "Contains persistent SQL stored procedures."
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
        let mut list: Vec<SystemProcedure> = ctx
            .procedures()?
            .into_iter()
            .filter(|p| {
                filter.allows(0, p.database_name.as_bytes())
                    && filter.allows(1, p.procedure_name.as_bytes())
            })
            .collect();
        list.sort_by(|a, b| {
            a.database_name
                .as_bytes()
                .cmp(b.database_name.as_bytes())
                .then_with(|| a.procedure_name.as_bytes().cmp(b.procedure_name.as_bytes()))
        });
        Ok(list.into_iter().map(Object::Procedure).collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::Procedure(proc_row) = object else {
            return Ok(());
        };
        out.push(row(proc_row, need));
        Ok(())
    }
}

/** Materialize one stored procedure row from the statement snapshot. */
fn row(proc_row: &SystemProcedure, need: &Need) -> Row {
    let mut row = Cells::new(need);
    row.put(|| string(&proc_row.database_name))
        .put(|| string(&proc_row.procedure_name))
        .put(|| Value::from_u128(proc_row.uuid))
        .put(|| string(&proc_row.parameters))
        .put(|| Value::UInt64(u64::from(proc_row.parameter_count)))
        .put(|| string(&proc_row.create_statement));
    row.finish()
}
