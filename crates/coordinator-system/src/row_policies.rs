/*!
 * `system.row_policies`: configured SQL RBAC row-level security policies.
 */

use coordinator_types::{Result, Row};

use crate::column::SystemColumn;
use crate::context::{SystemContext, SystemRowPolicy};
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{flag, nullable_string, string, strings};

/** Column index of `name` (pushdown key). */
const NAME: usize = 0;
/** Column index of `database` (pushdown key). */
const DATABASE: usize = 1;
/** Column index of `table` (pushdown key). */
const TABLE: usize = 2;

/** The columns of `system.row_policies`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new("name", "String", "Row policy name."),
    SystemColumn::new("database", "String", "Target database name."),
    SystemColumn::new("table", "String", "Target base table name."),
    SystemColumn::new(
        "mode",
        "LowCardinality(String)",
        "Policy combination mode: 'PERMISSIVE' or 'RESTRICTIVE'.",
    ),
    SystemColumn::new(
        "command",
        "LowCardinality(String)",
        "Statement operation scope: 'ALL', 'SELECT', 'INSERT', 'UPDATE', or 'DELETE'.",
    ),
    SystemColumn::new(
        "using_expression",
        "Nullable(String)",
        "Canonical SQL predicate filtering existing rows (USING), or NULL when absent.",
    ),
    SystemColumn::new(
        "with_check_expression",
        "Nullable(String)",
        "Canonical SQL predicate checking written rows (WITH CHECK), or NULL when absent.",
    ),
    SystemColumn::new(
        "apply_to_all",
        "Bool",
        "Whether the policy targets ALL users and roles (minus apply_to_except).",
    ),
    SystemColumn::new(
        "apply_to_list",
        "Array(String)",
        "Explicitly targeted user and role names when apply_to_all is false.",
    ),
    SystemColumn::new(
        "apply_to_except",
        "Array(String)",
        "User and role names excluded from this policy via EXCEPT.",
    ),
];

/** `system.row_policies`. */
pub(crate) struct RowPolicies;

impl SystemTable for RowPolicies {
    fn name(&self) -> &'static str {
        "row_policies"
    }

    fn engine(&self) -> &'static str {
        "SystemRowPolicies"
    }

    fn comment(&self) -> &'static str {
        "Contains configured SQL row-level security policies visible to the current session."
    }

    fn columns(&self) -> &'static [SystemColumn] {
        COLUMNS
    }

    fn key_columns(&self) -> &'static [usize] {
        &[DATABASE, TABLE, NAME]
    }

    fn objects<'c>(
        &self,
        ctx: &dyn SystemContext<'c>,
        filter: &SystemFilter,
    ) -> Result<Vec<Object<'c>>> {
        Ok(ctx
            .row_policies()
            .into_iter()
            .filter(|policy| {
                filter.allows(DATABASE, policy.database.as_bytes())
                    && filter.allows(TABLE, policy.table.as_bytes())
                    && filter.allows(NAME, policy.name.as_bytes())
            })
            .map(Object::RowPolicy)
            .collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::RowPolicy(info) = object else {
            return Ok(());
        };
        out.push(row(info, need));
        Ok(())
    }
}

fn row(info: &SystemRowPolicy, need: &Need) -> Row {
    let mut row = Cells::new(need);
    row.put(|| string(&info.name))
        .put(|| string(&info.database))
        .put(|| string(&info.table))
        .put(|| string(&info.mode))
        .put(|| string(&info.command))
        .put(|| nullable_string(info.using_expression.as_deref()))
        .put(|| nullable_string(info.with_check_expression.as_deref()))
        .put(|| flag(info.apply_to_all))
        .put(|| strings(info.apply_to_list.iter().map(String::as_str)))
        .put(|| strings(info.apply_to_except.iter().map(String::as_str)));
    row.finish()
}
