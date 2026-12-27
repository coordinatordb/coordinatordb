/*!
 * `system.settings_profiles`: configured SQL RBAC settings profiles and inheritance links.
 */

use coordinator_types::{Result, Row};

use crate::column::SystemColumn;
use crate::context::{SystemContext, SystemSettingsProfile};
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{flag, string, strings};

/** Column index of `name` (pushdown key). */
const NAME: usize = 0;

/** The columns of `system.settings_profiles`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new("name", "String", "Settings profile name."),
    SystemColumn::new(
        "settings",
        "String",
        "Canonical summary of setting defaults and MIN/MAX/READONLY/WRITABLE constraints.",
    ),
    SystemColumn::new(
        "inherit",
        "Array(String)",
        "Ordered list of parent settings profiles inherited by this profile.",
    ),
    SystemColumn::new(
        "apply_to_all",
        "Bool",
        "Whether the profile targets ALL users and roles (minus apply_to_except).",
    ),
    SystemColumn::new(
        "apply_to_list",
        "Array(String)",
        "Explicitly targeted user and role names when apply_to_all is false.",
    ),
    SystemColumn::new(
        "apply_to_except",
        "Array(String)",
        "User and role names excluded from this profile via EXCEPT.",
    ),
];

/** `system.settings_profiles`. */
pub(crate) struct SettingsProfiles;

impl SystemTable for SettingsProfiles {
    fn name(&self) -> &'static str {
        "settings_profiles"
    }

    fn engine(&self) -> &'static str {
        "SystemSettingsProfiles"
    }

    fn comment(&self) -> &'static str {
        "Contains configured SQL settings profiles visible to the current session."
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
            .settings_profiles()
            .into_iter()
            .filter(|profile| filter.allows(NAME, profile.name.as_bytes()))
            .map(Object::SettingsProfile)
            .collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::SettingsProfile(info) = object else {
            return Ok(());
        };
        out.push(row(info, need));
        Ok(())
    }
}

fn row(info: &SystemSettingsProfile, need: &Need) -> Row {
    let mut row = Cells::new(need);
    row.put(|| string(&info.name))
        .put(|| string(&info.settings))
        .put(|| strings(info.inherit.iter().map(String::as_str)))
        .put(|| flag(info.apply_to_all))
        .put(|| strings(info.apply_to_list.iter().map(String::as_str)))
        .put(|| strings(info.apply_to_except.iter().map(String::as_str)));
    row.finish()
}
