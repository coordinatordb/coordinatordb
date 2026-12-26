/*!
 * `system.roles`: configured SQL and `users.xml` roles.
 */

use coordinator_types::{Result, Row};

use crate::column::SystemColumn;
use crate::context::{SystemContext, SystemRole};
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::string;

/** Column index of `role_name` (primary lookup key for pushdown filters). */
const ROLE_NAME: usize = 0;

/** The columns of `system.roles`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new("role_name", "String", "Role name."),
    SystemColumn::new(
        "source",
        "LowCardinality(String)",
        "Origin of the role entry: 'sql' or 'config'.",
    ),
];

/** `system.roles`. */
pub(crate) struct Roles;

impl SystemTable for Roles {
    fn name(&self) -> &'static str {
        "roles"
    }

    fn engine(&self) -> &'static str {
        "SystemRoles"
    }

    fn comment(&self) -> &'static str {
        "Contains SQL-managed and static configuration roles."
    }

    fn columns(&self) -> &'static [SystemColumn] {
        COLUMNS
    }

    fn key_columns(&self) -> &'static [usize] {
        &[ROLE_NAME]
    }

    fn objects<'c>(
        &self,
        ctx: &dyn SystemContext<'c>,
        filter: &SystemFilter,
    ) -> Result<Vec<Object<'c>>> {
        Ok(ctx
            .roles()
            .into_iter()
            .filter(|role| filter.allows(ROLE_NAME, role.role_name.as_bytes()))
            .map(Object::Role)
            .collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::Role(info) = object else {
            return Ok(());
        };
        out.push(row(info, need));
        Ok(())
    }
}

fn row(info: &SystemRole, need: &Need) -> Row {
    let mut row = Cells::new(need);
    row.put(|| string(&info.role_name))
        .put(|| string(&info.source));
    row.finish()
}
