/*! The built-in table-function catalog. */

use coordinator_functions::{FUNCTION_NAMES, FunctionKind};
use coordinator_types::{Result, Row};

use crate::column::{SystemColumn, column_position};
use crate::context::SystemContext;
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{flag, string};

/** `system.source_functions` schema. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new("function_name", "String", "Name of a table function."),
    SystemColumn::new(
        "summary",
        "String",
        "Brief description of a table function.",
    ),
    SystemColumn::new(
        "allowed_in_read_only_mode",
        "UInt8",
        "Flag that indicated whether a readonly user may use this function.",
    ),
];

const NAME: usize = column_position(COLUMNS, "function_name");

/** `system.source_functions`, computed from the same metadata as `system.sql_functions`. */
pub(crate) struct TableFunctions;

impl SystemTable for TableFunctions {
    fn name(&self) -> &'static str {
        "source_functions"
    }

    fn engine(&self) -> &'static str {
        "SystemTableFunctions"
    }

    fn comment(&self) -> &'static str {
        "Contains a list of table functions."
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
        let mut out: Vec<Object<'c>> = FUNCTION_NAMES
            .iter()
            .filter(|function| {
                function.kind == FunctionKind::Table
                    && filter.allows(NAME, function.name.as_bytes())
            })
            .map(Object::Function)
            .collect();
        for function in ctx.catalog().user_functions()? {
            if function.is_table() && filter.allows(NAME, function.name.as_bytes()) {
                out.push(Object::UserFunction(function));
            }
        }
        Ok(out)
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        match object {
            Object::Function(function) => {
                let mut row = Cells::new(need);
                row.put(|| string(function.name))
                    .put(|| string(function.documentation.description))
                    .put(|| flag(function.allow_readonly));
                out.push(row.finish());
            }
            Object::UserFunction(function) => {
                let mut row = Cells::new(need);
                row.put(|| string(&function.name))
                    .put(|| string("SQL user-defined table function."))
                    .put(|| flag(true));
                out.push(row.finish());
            }
            _ => {}
        }
        Ok(())
    }
}
