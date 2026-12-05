/*! Storage policies and the disks reachable through their volumes. */

use coordinator_types::{Result, Row};

use crate::column::{SystemColumn, column_position};
use crate::context::SystemContext;
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::registry;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{string, strings};

/** The columns of `system.placement_policies`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new("placement_policy", "String", "Name of the storage policy."),
    SystemColumn::new("placement_volume", "String", "Name of the policy's volume."),
    SystemColumn::new(
        "disk_names",
        "Array(String)",
        "Ordered disks of the volume.",
    ),
];

/** The column the rows are narrowed by. */
const POLICY_NAME: usize = column_position(COLUMNS, "placement_policy");

/** `system.placement_policies`. */
pub(crate) struct StoragePolicies;

impl SystemTable for StoragePolicies {
    fn name(&self) -> &'static str {
        "placement_policies"
    }

    fn engine(&self) -> &'static str {
        "SystemStoragePolicies"
    }

    fn comment(&self) -> &'static str {
        "Contains storage policies and the disks of their volumes."
    }

    fn columns(&self) -> &'static [SystemColumn] {
        COLUMNS
    }

    fn key_columns(&self) -> &'static [usize] {
        &[POLICY_NAME]
    }

    fn objects<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        _filter: &SystemFilter,
    ) -> Result<Vec<Object<'c>>> {
        Ok(vec![Object::SystemTable(
            registry::lookup(self.name()).expect("registered system table"),
        )])
    }

    fn rows<'c>(
        &self,
        ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::SystemTable(id) = object else {
            return Ok(());
        };
        let _ = id;
        for policy in ctx.storage_policies()? {
            out.push({
                let mut row = Cells::new(need);
                row.put(|| string(&policy.name))
                    .put(|| string(&policy.volume))
                    .put(|| strings(policy.disks.iter().map(String::as_str)));
                row.finish()
            });
        }
        Ok(())
    }
}
