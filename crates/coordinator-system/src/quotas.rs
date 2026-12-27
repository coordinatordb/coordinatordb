/*!
 * `system.quotas`: configured SQL RBAC resource quota definitions.
 */

use coordinator_types::{Result, Row};

use crate::column::SystemColumn;
use crate::context::{SystemContext, SystemQuota};
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{flag, string, strings};

/** Column index of `name` (pushdown key). */
const NAME: usize = 0;

/** The columns of `system.quotas`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new("name", "String", "Resource quota name."),
    SystemColumn::new(
        "key_type",
        "LowCardinality(String)",
        "Quota accounting bucket key: 'NONE', 'USER_NAME', or 'CLIENT_KEY'.",
    ),
    SystemColumn::new(
        "intervals",
        "String",
        "Canonical summary of configured time intervals and resource limits.",
    ),
    SystemColumn::new(
        "apply_to_all",
        "Bool",
        "Whether the quota targets ALL users and roles (minus apply_to_except).",
    ),
    SystemColumn::new(
        "apply_to_list",
        "Array(String)",
        "Explicitly targeted user and role names when apply_to_all is false.",
    ),
    SystemColumn::new(
        "apply_to_except",
        "Array(String)",
        "User and role names excluded from this quota via EXCEPT.",
    ),
];

/** `system.quotas`. */
pub(crate) struct Quotas;

impl SystemTable for Quotas {
    fn name(&self) -> &'static str {
        "quotas"
    }

    fn engine(&self) -> &'static str {
        "SystemQuotas"
    }

    fn comment(&self) -> &'static str {
        "Contains configured SQL resource quotas visible to the current session."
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
            .quotas()
            .into_iter()
            .filter(|quota| filter.allows(NAME, quota.name.as_bytes()))
            .map(Object::Quota)
            .collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::Quota(info) = object else {
            return Ok(());
        };
        out.push(row(info, need));
        Ok(())
    }
}

fn row(info: &SystemQuota, need: &Need) -> Row {
    let mut row = Cells::new(need);
    row.put(|| string(&info.name))
        .put(|| string(&info.key_type))
        .put(|| string(&info.intervals))
        .put(|| flag(info.apply_to_all))
        .put(|| strings(info.apply_to_list.iter().map(String::as_str)))
        .put(|| strings(info.apply_to_except.iter().map(String::as_str)));
    row.finish()
}
