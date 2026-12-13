/*!
 * `system.triggers`: one row per persistent or session-temporary SQL trigger visible in
 * the statement's catalog snapshot.
 */

use coordinator_types::{Result, Row, Value};

use crate::column::SystemColumn;
use crate::context::{SystemContext, SystemTrigger};
use crate::filter::SystemFilter;
use crate::objects::Object;
use crate::table::{Cells, Need, SystemTable};
use crate::values::{flag, string};

/** The columns of `system.triggers`, in schema order. */
const COLUMNS: &[SystemColumn] = &[
    SystemColumn::new(
        "database_name",
        "String",
        "Database holding the trigger; empty for triggers on session-scoped temporary tables.",
    ),
    SystemColumn::new("trigger_name", "String", "Name of the trigger."),
    SystemColumn::new("uuid", "UUID", "Stable UUID identifying the trigger."),
    SystemColumn::new(
        "table_name",
        "String",
        "Name of the table this trigger is attached to.",
    ),
    SystemColumn::new(
        "table_uuid",
        "UUID",
        "Stable UUID of the table this trigger is attached to.",
    ),
    SystemColumn::new(
        "timing",
        "LowCardinality(String)",
        "When the trigger fires relative to the write: BEFORE or AFTER.",
    ),
    SystemColumn::new(
        "events",
        "String",
        "DML events activating the trigger (e.g. INSERT, UPDATE OF col, DELETE).",
    ),
    SystemColumn::new(
        "level",
        "LowCardinality(String)",
        "Trigger granularity: ROW (FOR EACH ROW) or STATEMENT (FOR EACH STATEMENT).",
    ),
    SystemColumn::new(
        "enabled",
        "UInt8",
        "1 if the trigger is enabled, 0 if disabled via CHANGE TABLE ... DISABLE TRIGGER.",
    ),
    SystemColumn::new(
        "is_session_scoped",
        "UInt8",
        "1 for a trigger attached to a TEMPORARY table, 0 for a persistent trigger.",
    ),
    SystemColumn::new(
        "create_statement",
        "String",
        "Canonical CREATE TRIGGER statement defining this trigger.",
    ),
];

/** `system.triggers`. */
pub(crate) struct Triggers;

impl SystemTable for Triggers {
    fn name(&self) -> &'static str {
        "triggers"
    }

    fn engine(&self) -> &'static str {
        "SystemTriggers"
    }

    fn comment(&self) -> &'static str {
        "Contains persistent and session-scoped SQL triggers attached to tables."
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
        let mut list: Vec<SystemTrigger> = ctx
            .triggers()?
            .into_iter()
            .filter(|t| {
                filter.allows(0, t.database_name.as_bytes())
                    && filter.allows(1, t.trigger_name.as_bytes())
            })
            .collect();
        list.sort_by(|a, b| {
            a.database_name
                .as_bytes()
                .cmp(b.database_name.as_bytes())
                .then_with(|| a.trigger_name.as_bytes().cmp(b.trigger_name.as_bytes()))
        });
        Ok(list.into_iter().map(Object::Trigger).collect())
    }

    fn rows<'c>(
        &self,
        _ctx: &dyn SystemContext<'c>,
        object: &Object<'c>,
        need: &Need,
        out: &mut Vec<Row>,
    ) -> Result<()> {
        let Object::Trigger(trig) = object else {
            return Ok(());
        };
        out.push(row(trig, need));
        Ok(())
    }
}

/** Materialize one trigger row from the statement snapshot. */
fn row(trig: &SystemTrigger, need: &Need) -> Row {
    let mut row = Cells::new(need);
    row.put(|| string(&trig.database_name))
        .put(|| string(&trig.trigger_name))
        .put(|| Value::from_u128(trig.uuid))
        .put(|| string(&trig.table_name))
        .put(|| Value::from_u128(trig.table_uuid))
        .put(|| string(&trig.timing))
        .put(|| string(&trig.events))
        .put(|| string(&trig.level))
        .put(|| flag(trig.enabled))
        .put(|| flag(trig.is_session_scoped))
        .put(|| string(&trig.create_statement));
    row.finish()
}
