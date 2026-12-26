/*!
 * `system.role_grants`: role assignments to users and other roles.
 */

use coordinator_types::{Result, Row};

use crate::column::SystemColumn;
use crate::context::{SystemContext, SystemRoleGrant};
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{flag, string};

/** Column index of `grantee_name` (pushdown key). */
const GRANTEE_NAME: usize = 0;
/** Column index of `role_name` (pushdown key). */
const ROLE_NAME: usize = 2;

/** The columns of `system.role_grants`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new("grantee_name", "String", "User or role receiving the role."),
    SystemColumn::new(
        "grantee_kind",
        "LowCardinality(String)",
        "Kind of grantee: 'user' or 'role'.",
    ),
    SystemColumn::new("role_name", "String", "Name of the granted role."),
    SystemColumn::new(
        "with_admin_option",
        "Bool",
        "Whether the grantee can grant or revoke this role for others.",
    ),
    SystemColumn::new(
        "source",
        "LowCardinality(String)",
        "Origin of the role grant entry: 'sql' or 'config'.",
    ),
];

/** `system.role_grants`. */
pub(crate) struct RoleGrants;

impl SystemTable for RoleGrants {
    fn name(&self) -> &'static str {
        "role_grants"
    }

    fn engine(&self) -> &'static str {
        "SystemRoleGrants"
    }

    fn comment(&self) -> &'static str {
        "Contains role memberships granted to users and roles."
    }

    fn columns(&self) -> &'static [SystemColumn] {
        COLUMNS
    }

    fn key_columns(&self) -> &'static [usize] {
        &[GRANTEE_NAME, ROLE_NAME]
    }

    fn objects<'c>(
        &self,
        ctx: &dyn SystemContext<'c>,
        filter: &SystemFilter,
    ) -> Result<Vec<Object<'c>>> {
        Ok(ctx
            .role_grants()
            .into_iter()
            .filter(|grant| {
                filter.allows(GRANTEE_NAME, grant.grantee_name.as_bytes())
                    && filter.allows(ROLE_NAME, grant.role_name.as_bytes())
            })
            .map(Object::RoleGrant)
            .collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::RoleGrant(info) = object else {
            return Ok(());
        };
        out.push(row(info, need));
        Ok(())
    }
}

fn row(info: &SystemRoleGrant, need: &Need) -> Row {
    let mut row = Cells::new(need);
    row.put(|| string(&info.grantee_name))
        .put(|| string(&info.grantee_kind))
        .put(|| string(&info.role_name))
        .put(|| flag(info.with_admin_option))
        .put(|| string(&info.source));
    row.finish()
}
