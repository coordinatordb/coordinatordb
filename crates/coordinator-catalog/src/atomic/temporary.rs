/*! Session-local temporary tables, views, sequences, functions, and triggers. */

use super::AtomicCatalog;
use super::alter::{
    ColumnCommandsPlan, prepare_owned_sequences_for_table, reconcile_altered_owned_sequences,
};
use super::objects::user_function_def;
use super::persistence::{initialize_part_generations, record_index_expressions};
use super::snapshot::CatalogSnapshot;
use super::state::Entry;
use crate::{SequenceDef, TableDef, TriggerDef, UserFunctionDef, ViewDef};
use coordinator_sql::{
    AlterCommand, AlterSequence, CreateFunction, CreateSequence, CreateTable, CreateTableBody,
    CreateTrigger, CreateView, Layout, TableConstraintKind, format_create_table,
    format_create_view,
};
use coordinator_types::{DatabaseId, Error, ErrorCode, Result, new_uuid};
use std::collections::BTreeMap;
use std::sync::Arc;

/** A connection's temporary definitions. */
#[derive(Clone, Default)]
pub struct TemporaryCatalog {
    pub(super) tables: Arc<BTreeMap<String, Entry>>,
    pub(super) views: Arc<BTreeMap<String, Arc<ViewDef>>>,
    pub(super) sequences: Arc<BTreeMap<String, Arc<SequenceDef>>>,
    pub(super) functions: Arc<BTreeMap<String, Arc<UserFunctionDef>>>,
    pub(super) triggers: Arc<BTreeMap<String, Arc<TriggerDef>>>,
}

impl TemporaryCatalog {
    /** Return whether a session-local temporary table, view, or sequence named `name` exists. */
    pub fn contains_object(&self, name: &str) -> bool {
        let key = name.to_ascii_lowercase();
        self.tables.contains_key(&key)
            || self.views.contains_key(&key)
            || self.sequences.contains_key(&key)
    }

    /** Whether this session has no temporary tables, views, sequences, functions, or triggers. */
    pub fn is_empty(&self) -> bool {
        self.tables.is_empty()
            && self.views.is_empty()
            && self.sequences.is_empty()
            && self.functions.is_empty()
            && self.triggers.is_empty()
    }

    /** Look up one session-local temporary function by exact case-sensitive name. */
    pub fn function(&self, name: &str) -> Option<&UserFunctionDef> {
        self.functions.get(name).map(|f| &**f)
    }

    /** Iterate over all session-local temporary functions. */
    pub fn functions(&self) -> impl Iterator<Item = &UserFunctionDef> {
        self.functions.values().map(|f| &**f)
    }

    /** Create or replace a session-local temporary SQL function. */
    pub fn create_function(&mut self, create: &CreateFunction) -> Result<UserFunctionDef> {
        if let Some(existing) = self.functions.get(&create.name) {
            if create.if_not_exists {
                return Ok((**existing).clone());
            }
            if !create.or_replace {
                return Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    format!("Temporary function {} already exists", create.name),
                ));
            }
        }
        let def = user_function_def(create)?;
        Arc::make_mut(&mut self.functions).insert(def.name.clone(), Arc::new(def.clone()));
        Ok(def)
    }

    /** Drop a session-local temporary SQL function. Returns `true` if one existed. */
    pub fn drop_function(&mut self, name: &str, if_exists: bool) -> Result<bool> {
        if self.functions.contains_key(name) {
            Arc::make_mut(&mut self.functions).remove(name);
            return Ok(true);
        }
        if if_exists {
            Ok(false)
        } else {
            Err(Error::new(
                ErrorCode::UnknownFunction,
                format!("Unknown temporary function {name}"),
            ))
        }
    }

    /** Look up one session-local temporary table by name. */
    pub fn table(&self, name: &str) -> Option<&TableDef> {
        self.tables
            .get(&name.to_ascii_lowercase())
            .map(|entry| entry.table.as_ref())
    }

    /** Look up one session-local temporary view by name. */
    pub fn view(&self, name: &str) -> Option<&ViewDef> {
        self.views.get(&name.to_ascii_lowercase()).map(|v| &**v)
    }

    /** Return a cloned temporary catalog with `def` overlaid for cycle/schema validation. */
    pub fn with_view_override(&self, def: ViewDef) -> Self {
        let mut next = self.clone();
        Arc::make_mut(&mut next.views).insert(def.name.to_ascii_lowercase(), Arc::new(def));
        next
    }

    /**
     * Create or replace a session-local temporary view.
     *
     * # Returns
     *
     * `(def, replaced_old_uuid)` where `replaced_old_uuid` is `Some` when `OR REPLACE`
     * replaced a previous temporary view with a different UUID.
     */
    pub fn create_view(
        &mut self,
        catalog: &AtomicCatalog,
        create: &CreateView,
        home_database: &str,
    ) -> Result<(ViewDef, Option<u128>)> {
        let key = create.name.name.to_ascii_lowercase();
        if self.tables.contains_key(&key) {
            return Err(Error::new(
                ErrorCode::ObjectAlreadyExists,
                format!("Temporary table {} already exists", create.name.name),
            ));
        }
        let existing = self.views.get(&key).cloned();
        if let Some(old) = &existing
            && !create.or_replace
        {
            return if create.if_not_exists {
                Ok(((**old).clone(), None))
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    format!("Temporary view {} already exists", create.name.name),
                ))
            };
        }
        let (uuid, replaced_uuid) = if let Some(old) = &existing {
            (old.uuid, None)
        } else {
            let uuid = create.uuid.map_or_else(new_uuid, Ok)?;
            catalog.validate_new_uuid(&catalog.plain_snapshot(), uuid)?;
            catalog
                .shared
                .temporary_uuids
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(uuid);
            (uuid, None)
        };
        let mut stored = create.clone();
        stored.name.schema = Some(home_database.to_string());
        stored.uuid = Some(uuid);
        stored.temp = true;
        stored.or_replace = false;
        stored.if_not_exists = false;
        let def = ViewDef {
            uuid,
            name: create.name.name.clone(),
            sql: format_create_view(&stored, None, Layout::OneLine),
        };
        Arc::make_mut(&mut self.views).insert(key, Arc::new(def.clone()));
        Ok((def, replaced_uuid))
    }

    /** Drop a session-local temporary view by name. */
    pub fn drop_view(&mut self, name: &str, if_exists: bool) -> Result<Option<ViewDef>> {
        let key = name.to_ascii_lowercase();
        let Some(existing) = Arc::make_mut(&mut self.views).remove(&key) else {
            return if if_exists {
                Ok(None)
            } else {
                Err(Error::new(
                    ErrorCode::UnknownView,
                    format!("Unknown temporary view {name}"),
                ))
            };
        };
        Ok(Some((*existing).clone()))
    }

    /** Create a session-local temporary sequence. */
    pub fn create_sequence(
        &mut self,
        catalog: &AtomicCatalog,
        create: &CreateSequence,
    ) -> Result<(SequenceDef, bool)> {
        let key = create.name.name.to_ascii_lowercase();
        if let Some(existing) = self.sequences.get(&key) {
            return if create.if_not_exists {
                Ok(((**existing).clone(), false))
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    format!("Temporary sequence {} already exists", create.name.name),
                ))
            };
        }
        let uuid = create.uuid.map_or_else(new_uuid, Ok)?;
        catalog.validate_new_uuid(&catalog.plain_snapshot(), uuid)?;
        let def = SequenceDef::from_create_ast(create, uuid)?;
        catalog
            .shared
            .temporary_uuids
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(uuid);
        Arc::make_mut(&mut self.sequences).insert(key, Arc::new(def.clone()));
        Ok((def, true))
    }

    /** Modify a session-local temporary sequence definition. */
    pub fn alter_sequence(
        &mut self,
        alter: &AlterSequence,
    ) -> Result<Option<(SequenceDef, Option<i128>)>> {
        let key = alter.name.name.to_ascii_lowercase();
        let Some(existing) = self.sequences.get(&key).cloned() else {
            return if alter.if_exists {
                Ok(None)
            } else {
                Err(Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown temporary sequence {}", alter.name.name),
                ))
            };
        };
        let (updated, restart) = existing.apply_change(alter)?;
        Arc::make_mut(&mut self.sequences).insert(key, Arc::new(updated.clone()));
        Ok(Some((updated, restart)))
    }

    /** Drop a session-local temporary sequence, refusing to drop one owned by a temp table column. */
    pub fn drop_sequence(&mut self, name: &str, if_exists: bool) -> Result<Option<SequenceDef>> {
        let key = name.to_ascii_lowercase();
        let Some(existing) = self.sequences.get(&key).cloned() else {
            return if if_exists {
                Ok(None)
            } else {
                Err(Error::new(
                    ErrorCode::UnknownTable,
                    format!("Unknown temporary sequence {name}"),
                ))
            };
        };
        if let Some(table_uuid) = existing.owned_by_table_uuid
            && let Some(owner) = self
                .tables
                .values()
                .find(|entry| entry.table.storage.table_id == table_uuid)
        {
            let col = existing.owned_by_column.as_deref().unwrap_or("");
            return Err(Error::new(
                ErrorCode::DependentObjectsExist,
                format!(
                    "Cannot drop temporary sequence {name} because column {}.{col} requires it",
                    owner.table.name
                ),
            ));
        }
        Arc::make_mut(&mut self.sequences).remove(&key);
        Ok(Some((*existing).clone()))
    }

    pub fn plan_column_commands(
        &self,
        catalog: &AtomicCatalog,
        current: DatabaseId,
        name: &str,
        commands: &[AlterCommand],
    ) -> Result<ColumnCommandsPlan> {
        let entry = self
            .tables
            .get(&name.to_ascii_lowercase())
            .ok_or_else(|| Error::new(ErrorCode::UnknownTable, format!("Unknown table {name}")))?;
        let snapshot = catalog.snapshot(current, self);
        catalog.plan_columns(&snapshot, DatabaseId::TEMPORARY, entry, commands)
    }

    pub fn create_table(
        &mut self,
        catalog: &AtomicCatalog,
        current: DatabaseId,
        create: &CreateTable,
    ) -> Result<TableDef> {
        let _guard = catalog
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        catalog.prepare()?;
        let key = create.name.name.to_ascii_lowercase();
        if let Some(entry) = self.tables.get(&key) {
            return if create.if_not_exists {
                Ok((*entry.table).clone())
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    "Temporary table already exists",
                ))
            };
        }
        if self.views.contains_key(&key) {
            return Err(Error::new(
                ErrorCode::ObjectAlreadyExists,
                "Temporary view with the same name already exists",
            ));
        }
        let uuid = create.uuid.map_or_else(new_uuid, Ok)?;
        catalog.validate_new_uuid(&catalog.plain_snapshot(), uuid)?;
        let mut create = create.clone();
        initialize_part_generations(&mut create)?;
        let mut def = catalog.build_table(&create, uuid)?;
        if let Some(canonical) = &def.storage.clause {
            create.storage = Some(canonical.clone());
        }
        record_index_expressions(&mut create, &def);
        def.storage.metadata_revision = new_uuid()?;
        let snapshot = CatalogSnapshot {
            state: Arc::clone(
                &catalog
                    .shared
                    .state
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            ),
            temporary: self.clone(),
            current,
            current_name: None,
            root: catalog.root.clone(),
        };
        crate::constraints::link_constraints(&snapshot, DatabaseId::TEMPORARY, &mut def)?;
        let owned_sequences = prepare_owned_sequences_for_table(
            &snapshot,
            DatabaseId::TEMPORARY,
            "",
            uuid,
            &mut create,
            &mut def,
            |seq_uuid| catalog.validate_new_uuid(&catalog.plain_snapshot(), seq_uuid),
        )?;
        if let CreateTableBody::Columns { constraints, .. } = &mut create.body {
            for (constraint, bound) in constraints
                .iter_mut()
                .filter_map(|constraint| match &mut constraint.kind {
                    TableConstraintKind::ForeignKey(key) => Some(key),
                    _ => None,
                })
                .zip(&def.constraints.foreign_keys)
            {
                constraint.referenced_uuid = bound.parent_uuid;
            }
        }
        // Temporary bindings are session-local even when their engine is durable on disk.
        def.storage.own_files = false;
        if def.storage.own_files {
            catalog.create_table_directory("system", uuid)?;
        }
        if let Err(error) = catalog.binder.table_created(&catalog.files, &def) {
            catalog.discard_unpublished(&def);
            return Err(error);
        }
        {
            let mut temp_uuids = catalog
                .shared
                .temporary_uuids
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            temp_uuids.insert(uuid);
            for seq in &owned_sequences {
                temp_uuids.insert(seq.uuid);
            }
        }
        Arc::make_mut(&mut self.tables).insert(
            key,
            Entry {
                table: Arc::new(def.clone()),
                sql: Arc::from(format_create_table(&create, Layout::OneLine)),
            },
        );
        for seq in owned_sequences {
            Arc::make_mut(&mut self.sequences).insert(seq.name.to_ascii_lowercase(), Arc::new(seq));
        }
        Ok(def)
    }

    pub fn drop_table(&mut self, name: &str, if_exists: bool) -> Result<Option<TableDef>> {
        match Arc::make_mut(&mut self.tables).remove(&name.to_ascii_lowercase()) {
            Some(entry) => {
                let table_uuid = entry.table.storage.table_id;
                let owned_keys: Vec<String> = self
                    .sequences
                    .iter()
                    .filter(|(_, seq)| seq.owned_by_table_uuid == Some(table_uuid))
                    .map(|(k, _)| k.clone())
                    .collect();
                for seq_key in owned_keys {
                    Arc::make_mut(&mut self.sequences).remove(&seq_key);
                }
                let trig_keys: Vec<String> = self
                    .triggers
                    .iter()
                    .filter(|(_, trig)| trig.table_uuid == table_uuid)
                    .map(|(k, _)| k.clone())
                    .collect();
                for trig_key in trig_keys {
                    Arc::make_mut(&mut self.triggers).remove(&trig_key);
                }
                Ok(Some((*entry.table).clone()))
            }
            None if if_exists => Ok(None),
            None => Err(Error::new(
                ErrorCode::UnknownTable,
                format!("Unknown temporary table {name}"),
            )),
        }
    }

    pub fn alter_columns(
        &mut self,
        catalog: &AtomicCatalog,
        current: DatabaseId,
        name: &str,
        commands: &[AlterCommand],
        prepare: impl FnOnce(&TableDef, &ColumnCommandsPlan) -> Result<()>,
    ) -> Result<TableDef> {
        let key = name.to_ascii_lowercase();
        let entry = self.tables.get(&key).cloned().ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownTable,
                format!("Unknown temporary table {name}"),
            )
        })?;
        let snapshot = catalog.snapshot(current, self);
        let mut plan = catalog.plan_columns(&snapshot, DatabaseId::TEMPORARY, &entry, commands)?;
        let (added_sequences, renamed_sequences, dropped_sequences) =
            reconcile_altered_owned_sequences(
                &snapshot,
                DatabaseId::TEMPORARY,
                &entry.table,
                &mut plan,
                |seq_uuid| catalog.validate_new_uuid(&catalog.plain_snapshot(), seq_uuid),
            )?;
        prepare(&entry.table, &plan)?;
        let def = plan.def;
        Arc::make_mut(&mut self.tables).insert(
            key,
            Entry {
                table: Arc::new(def.clone()),
                sql: Arc::from(plan.sql),
            },
        );
        for seq in dropped_sequences {
            Arc::make_mut(&mut self.sequences).remove(&seq.name.to_ascii_lowercase());
        }
        for seq in added_sequences {
            Arc::make_mut(&mut self.sequences).insert(seq.name.to_ascii_lowercase(), Arc::new(seq));
        }
        for seq in renamed_sequences {
            Arc::make_mut(&mut self.sequences).insert(seq.name.to_ascii_lowercase(), Arc::new(seq));
        }
        Ok(def)
    }

    /** Create or replace a session-local trigger on a temporary table. */
    pub fn create_trigger(
        &mut self,
        catalog: &AtomicCatalog,
        create: &CreateTrigger,
    ) -> Result<Option<TriggerDef>> {
        let table_key = create.table.name.to_ascii_lowercase();
        let entry = self.tables.get(&table_key).cloned().ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownTable,
                format!("Unknown temporary table {}", create.table.name),
            )
        })?;
        let key = create.name.to_ascii_lowercase();
        if self.triggers.contains_key(&key) {
            if create.if_not_exists {
                return Ok(None);
            }
            if !create.or_replace {
                return Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    format!("Temporary trigger {} already exists", create.name),
                ));
            }
        }
        let uuid = catalog.allocate_uuid()?;
        let def = TriggerDef::from_create_ast(
            create,
            uuid,
            DatabaseId::TEMPORARY,
            entry.table.storage.table_id,
            entry.table.name.clone(),
        );
        Arc::make_mut(&mut self.triggers).insert(key, Arc::new(def.clone()));
        Ok(Some(def))
    }

    /** Drop a session-local trigger on a temporary table. */
    pub fn drop_trigger(
        &mut self,
        name: &str,
        table_name: &str,
        if_exists: bool,
    ) -> Result<Option<TriggerDef>> {
        let key = name.to_ascii_lowercase();
        let Some(existing) = self.triggers.get(&key).cloned() else {
            if if_exists {
                return Ok(None);
            }
            return Err(Error::new(
                ErrorCode::UnknownTable,
                format!("Unknown temporary trigger {name} ON {table_name}"),
            ));
        };
        if !existing.table_name.eq_ignore_ascii_case(table_name) {
            if if_exists {
                return Ok(None);
            }
            return Err(Error::new(
                ErrorCode::UnknownTable,
                format!("Temporary trigger {name} does not belong to table {table_name}"),
            ));
        }
        Arc::make_mut(&mut self.triggers).remove(&key);
        Ok(Some((*existing).clone()))
    }

    /** Enable or disable one named trigger or `ALL` triggers on a temporary table. */
    pub fn set_triggers_enabled(
        &mut self,
        table_name: &str,
        trigger_name: Option<&str>,
        enabled: bool,
    ) -> Result<()> {
        let table_key = table_name.to_ascii_lowercase();
        let entry = self.tables.get(&table_key).cloned().ok_or_else(|| {
            Error::new(
                ErrorCode::UnknownTable,
                format!("Unknown temporary table {table_name}"),
            )
        })?;
        let table_uuid = entry.table.storage.table_id;
        let keys: Vec<String> = match trigger_name {
            Some(name) => {
                let key = name.to_ascii_lowercase();
                let Some(trig) = self.triggers.get(&key) else {
                    return Err(Error::new(
                        ErrorCode::UnknownTable,
                        format!("Unknown temporary trigger {name} ON {table_name}"),
                    ));
                };
                if trig.table_uuid != table_uuid {
                    return Err(Error::new(
                        ErrorCode::UnknownTable,
                        format!("Temporary trigger {name} does not belong to table {table_name}"),
                    ));
                }
                vec![key]
            }
            None => self
                .triggers
                .iter()
                .filter(|(_, t)| t.table_uuid == table_uuid)
                .map(|(k, _)| k.clone())
                .collect(),
        };
        let mut updates = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(trig) = self.triggers.get(&key) {
                updates.push((key, Arc::new(trig.with_enabled(enabled)?)));
            }
        }
        let map = Arc::make_mut(&mut self.triggers);
        for (k, v) in updates {
            map.insert(k, v);
        }
        Ok(())
    }

    /** Look up one temporary trigger by name. */
    pub fn trigger(&self, name: &str) -> Option<&TriggerDef> {
        self.triggers.get(&name.to_ascii_lowercase()).map(|t| &**t)
    }
}
