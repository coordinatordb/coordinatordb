/*! The built-in scalar, aggregate, window, and special-form function catalog. */

use coordinator_catalog::UserFunctionDef;
use coordinator_functions::{FUNCTION_NAMES, FunctionKind, FunctionName};
use coordinator_types::{Result, Row, Value};

use crate::column::{SystemColumn, column_position};
use crate::context::SystemContext;
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{flag, string};

/** `system.sql_functions` schema. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new("function_name", "String", "The name of the function."),
    SystemColumn::new(
        "is_aggregate_or_window",
        "UInt8",
        "Whether the function is an aggregate function.",
    ),
    SystemColumn::new(
        "name_is_case_insensitive",
        "UInt8",
        "Whether the function name can be used case-insensitively.",
    ),
    SystemColumn::new(
        "alias_target",
        "String",
        "The original function name, if the function name is an alias.",
    ),
    SystemColumn::new(
        "create_statement",
        "String",
        "The CREATE FUNCTION statement for a user-defined function; empty for built-in functions.",
    ),
    SystemColumn::new(
        "function_origin",
        "Enum8('System' = 0, 'SQLUserDefined' = 1, 'ExecutableUserDefined' = 2, 'WasmUserDefined' = 3)",
        "Origin of the function: System for built-in functions, SQLUserDefined for SQL user-defined functions.",
    ),
    SystemColumn::new(
        "summary",
        "String",
        "A high-level description what the function does.",
    ),
    SystemColumn::new("signature", "String", "Signature of the function."),
    SystemColumn::new("argument_descriptions", "String", "The function arguments."),
    SystemColumn::new(
        "parameter_descriptions",
        "String",
        "The function parameters (only for aggregate function).",
    ),
    SystemColumn::new(
        "return_description",
        "String",
        "What does the function return.",
    ),
    SystemColumn::new("usage_examples", "String", "Usage example."),
    SystemColumn::new(
        "first_catalog_version",
        "String",
        "Reference catalog version in which the function was first introduced; not a CoordinatorDB release.",
    ),
    SystemColumn::new(
        "function_categories",
        "String",
        "The category of the function.",
    ),
    SystemColumn::new(
        "is_deterministic",
        "Nullable(UInt8)",
        "Whether the function returns the same result for the same arguments. NULL when unknown (e.g. aggregate or user-defined functions).",
    ),
    SystemColumn::new(
        "accepts_lambda",
        "Nullable(UInt8)",
        "Whether the function is higher-order — i.e. accepts at least one lambda expression as an argument (e.g. array_map, array_filter, map_apply). NULL when unknown.",
    ),
];

const NAME: usize = column_position(COLUMNS, "function_name");

/** `system.sql_functions`, computed from the central function metadata. */
pub(crate) struct Functions;

impl SystemTable for Functions {
    fn name(&self) -> &'static str {
        "sql_functions"
    }

    fn engine(&self) -> &'static str {
        "SystemFunctions"
    }

    fn comment(&self) -> &'static str {
        "Contains a list of supported functions."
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
                function.kind != FunctionKind::Table
                    && filter.allows(NAME, function.name.as_bytes())
            })
            .map(Object::Function)
            .collect();
        for function in ctx.catalog().user_functions()? {
            if !function.is_table() && filter.allows(NAME, function.name.as_bytes()) {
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
            Object::Function(function) => out.push(row(function, need)),
            Object::UserFunction(function) => out.push(user_row(function, need)),
            _ => {}
        }
        Ok(())
    }
}

/** Materialize one metadata row only for columns the query actually reads. */
fn row(function: &'static FunctionName, need: &Need) -> Row {
    let docs = function.documentation;
    let mut row = Cells::new(need);
    row.put(|| string(function.name))
        .put(|| {
            flag(matches!(
                function.kind,
                FunctionKind::Aggregate | FunctionKind::Window
            ))
        })
        .put(|| flag(function.case_insensitive))
        .put(|| string(function.alias_to))
        .put(|| string(""))
        .put(|| Value::Int64(0))
        .put(|| string(docs.description))
        .put(|| string(docs.syntax))
        .put(|| string(docs.arguments))
        .put(|| string(docs.parameters))
        .put(|| string(docs.returned_value))
        .put(|| string(docs.examples))
        .put(|| string(docs.introduced_in))
        .put(|| string(docs.categories))
        .put(|| nullable_flag(docs.deterministic))
        .put(|| nullable_flag(docs.higher_order));
    row.finish()
}

/** Materialize one metadata row for a SQL user-defined scalar or aggregate function. */
fn user_row(function: &UserFunctionDef, need: &Need) -> Row {
    let mut row = Cells::new(need);
    row.put(|| string(&function.name))
        .put(|| flag(function.is_aggregate()))
        .put(|| flag(false))
        .put(|| string(""))
        .put(|| string(&function.sql))
        .put(|| Value::Int64(1))
        .put(|| string(""))
        .put(|| string(""))
        .put(|| string(""))
        .put(|| string(""))
        .put(|| string(""))
        .put(|| string(""))
        .put(|| string(""))
        .put(|| string(""))
        .put(|| Value::Null)
        .put(|| Value::Null);
    row.finish()
}

fn nullable_flag(value: Option<bool>) -> Value {
    value.map_or(Value::Null, |value| Value::UInt64(u64::from(value)))
}
