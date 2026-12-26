/*!
 * `system.grants`: explicit object and server privileges granted to users and roles.
 */

use coordinator_types::{Result, Row};

use crate::column::SystemColumn;
use crate::context::{SystemContext, SystemGrant};
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{flag, string};

/** Column index of `grantee_name` (pushdown key). */
const GRANTEE_NAME: usize = 0;
/** Column index of `database_name` (pushdown key). */
const DATABASE_NAME: usize = 4;
/** Column index of `object_name` (pushdown key). */
const OBJECT_NAME: usize = 5;

/** The columns of `system.grants`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new(
        "grantee_name",
        "String",
        "User or role receiving the privilege.",
    ),
    SystemColumn::new(
        "grantee_kind",
        "LowCardinality(String)",
        "Kind of grantee: 'user' or 'role'.",
    ),
    SystemColumn::new(
        "privilege",
        "LowCardinality(String)",
        "Granted privilege name (e.g. SELECT, INSERT, ALTER, SYSTEM, ACCESS).",
    ),
    SystemColumn::new(
        "object_kind",
        "LowCardinality(String)",
        "Target object namespace: TABLE, DICTIONARY, or PROCEDURE.",
    ),
    SystemColumn::new(
        "database_name",
        "String",
        "Target database name, or '*' for a global wildcard grant.",
    ),
    SystemColumn::new(
        "object_name",
        "String",
        "Target object name, or '*' for a database-wide or global wildcard grant.",
    ),
    SystemColumn::new(
        "with_grant_option",
        "Bool",
        "Whether the grantee may re-grant or revoke this privilege for others.",
    ),
    SystemColumn::new(
        "source",
        "LowCardinality(String)",
        "Origin of the privilege grant entry: 'sql' or 'config'.",
    ),
];

/** `system.grants`. */
pub(crate) struct Grants;

impl SystemTable for Grants {
    fn name(&self) -> &'static str {
        "grants"
    }

    fn engine(&self) -> &'static str {
        "SystemGrants"
    }

    fn comment(&self) -> &'static str {
        "Contains object and global privilege grants for users and roles."
    }

    fn columns(&self) -> &'static [SystemColumn] {
        COLUMNS
    }

    fn key_columns(&self) -> &'static [usize] {
        &[GRANTEE_NAME, DATABASE_NAME, OBJECT_NAME]
    }

    fn objects<'c>(
        &self,
        ctx: &dyn SystemContext<'c>,
        filter: &SystemFilter,
    ) -> Result<Vec<Object<'c>>> {
        Ok(ctx
            .grants()
            .into_iter()
            .filter(|grant| {
                filter.allows(GRANTEE_NAME, grant.grantee_name.as_bytes())
                    && filter.allows(DATABASE_NAME, grant.database_name.as_bytes())
                    && filter.allows(OBJECT_NAME, grant.object_name.as_bytes())
            })
            .map(Object::Grant)
            .collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::Grant(info) = object else {
            return Ok(());
        };
        out.push(row(info, need));
        Ok(())
    }
}

fn row(info: &SystemGrant, need: &Need) -> Row {
    let mut row = Cells::new(need);
    row.put(|| string(&info.grantee_name))
        .put(|| string(&info.grantee_kind))
        .put(|| string(&info.privilege))
        .put(|| string(&info.object_kind))
        .put(|| string(&info.database_name))
        .put(|| string(&info.object_name))
        .put(|| flag(info.with_grant_option))
        .put(|| string(&info.source));
    row.finish()
}
