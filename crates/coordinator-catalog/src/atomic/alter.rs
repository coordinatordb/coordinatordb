/*! `ALTER TABLE` column planning, execution, type resolution, and owned identity sequence reconciliation. */

use super::AtomicCatalog;
use super::persistence::{
    DROP_DELAY, encode_filename, now, object_path, record_index_expressions, sequence_path,
    write_atomic,
};
use super::snapshot::CatalogSnapshot;
use super::state::Entry;
use crate::{
    BindPurpose, Catalog, ColumnChange, ColumnTypeInference, SequenceDef, SequenceStateStore,
    TableDef, required_capabilities, table_def_from_ast,
};
use coordinator_sql::{
    AlterCommand, ColumnConstraint, ColumnConstraintKind, CreateTable, CreateTableBody,
    IdentityKind, IdentitySpec, Layout, SequenceOptions, Statement, TableConstraintKind,
    format_create_sequence, format_create_table, parse,
};
use coordinator_types::{
    DataType, DatabaseId, Error, ErrorCode, Result, new_uuid, table_data_path, uuid_text,
};
use std::collections::BTreeSet;
use std::sync::Arc;

/** A fully validated replacement definition and its storage mutation commands. */
pub struct ColumnCommandsPlan {
    pub def: TableDef,
    pub changes: Vec<ColumnChange>,
    pub texts: Vec<String>,
    pub sql: String,
}

impl AtomicCatalog {
    pub(crate) fn plan_columns(
        &self,
        snapshot: &CatalogSnapshot,
        db: DatabaseId,
        before: &Entry,
        commands: &[AlterCommand],
    ) -> Result<ColumnCommandsPlan> {
        let triggers = snapshot.triggers_on_table(before.table.storage.table_id);
        if !triggers.is_empty() {
            for cmd in commands {
                if let AlterCommand::DropColumn { name, .. } = cmd {
                    for trig in &triggers {
                        let used = trig.events.iter().any(|ev| match ev {
                            coordinator_sql::TriggerEvent::Update { columns } => {
                                columns.iter().any(|c| c.eq_ignore_ascii_case(name))
                            }
                            _ => false,
                        });
                        if used {
                            return Err(Error::new(
                                ErrorCode::DependentObjectsExist,
                                format!(
                                    "Cannot drop column `{name}` because trigger {} depends on it",
                                    trig.name
                                ),
                            ));
                        }
                    }
                }
            }
        }
        let keys: Vec<String> =
            before
                .table
                .storage
                .sorting_key
                .as_ref()
                .map_or_else(Vec::new, |key| {
                    key.columns
                        .iter()
                        .map(|&column| before.table.columns[column].name.clone())
                        .collect()
                });
        let inference = self.inference_for(&snapshot.state.user_functions);
        let mut applied = crate::alter_columns::apply_commands(
            &before.sql,
            &before.table.name,
            &keys,
            ColumnTypes {
                inference: Some(&*inference),
            },
            commands,
        )?;
        let ast = parse(&applied.sql)?;
        let [Statement::CreateTable(create)] = ast.statements.as_slice() else {
            return Err(Error::internal("Invalid column definition"));
        };
        let mut create = (**create).clone();
        let mut checked = create.clone();
        checked.name.name = before.table.name.clone();
        let mut def = table_def_from_ast(&checked, Some(&*inference))?;
        record_index_expressions(&mut create, &def);
        // Values under a new type cannot use summaries written with the old type.
        // This also covers indexes that read the changed column through an alias.
        if let CreateTableBody::Columns { constraints, .. } = &mut create.body {
            let projections = def.storage.projections.as_mut().map(Arc::make_mut);
            for projection in projections.into_iter().flatten() {
                if !before
                    .table
                    .projections()
                    .iter()
                    .any(|old| old.id == projection.id)
                {
                    continue;
                }
                let changed = applied.changes.iter().any(|change| {
                    let ColumnChange::Modify { name, .. } = change else {
                        return false;
                    };
                    projection
                        .keys
                        .iter()
                        .copied()
                        .chain(projection.aggregates.iter().filter_map(|a| a.column))
                        .any(|i| def.columns[i].name.eq_ignore_ascii_case(name))
                });
                if changed {
                    applied.changes.push(ColumnChange::DropIndex(projection.id));
                    projection.id = new_uuid()?;
                    applied
                        .changes
                        .push(ColumnChange::BuildIndex(projection.id));
                    let declaration = constraints
                        .iter_mut()
                        .find_map(|constraint| match &mut constraint.kind {
                            TableConstraintKind::Projection(p)
                                if p.name.eq_ignore_ascii_case(&projection.name) =>
                            {
                                Some(p)
                            }
                            _ => None,
                        })
                        .ok_or_else(|| Error::internal("Missing projection declaration"))?;
                    declaration.id = Some(projection.id);
                }
            }
            for index in &mut def.storage.skipping_indexes {
                let Some(old) = before
                    .table
                    .skipping_indexes()
                    .iter()
                    .find(|i| i.id == index.id)
                else {
                    continue;
                };
                let changed_input_type = applied.changes.iter().any(|change| {
                    let ColumnChange::Modify { name, .. } = change else {
                        return false;
                    };
                    old.dependencies
                        .iter()
                        .any(|&i| before.table.columns[i].name.eq_ignore_ascii_case(name))
                        || index
                            .dependencies
                            .iter()
                            .any(|&i| def.columns[i].name.eq_ignore_ascii_case(name))
                });
                let changed_alias = commands.iter().any(|command| {
                    let AlterCommand::ModifyColumn { def: column, .. } = command else {
                        return false;
                    };
                    index
                        .aliases
                        .iter()
                        .any(|&i| def.columns[i].name.eq_ignore_ascii_case(&column.name))
                });
                if !changed_input_type && !changed_alias {
                    continue;
                }
                applied.changes.push(ColumnChange::DropIndex(index.id));
                index.id = new_uuid()?;
                applied.changes.push(ColumnChange::BuildIndex(index.id));
                let declaration = constraints
                    .iter_mut()
                    .find_map(|c| match &mut c.kind {
                        TableConstraintKind::Index(i)
                            if i.name.eq_ignore_ascii_case(&index.name) =>
                        {
                            Some(i)
                        }
                        _ => None,
                    })
                    .ok_or_else(|| Error::internal("Missing index declaration"))?;
                declaration.id = Some(index.id);
                if applied.texts.is_empty() {
                    applied.texts = commands
                        .iter()
                        .map(coordinator_sql::format_alter_command)
                        .collect();
                }
            }
        }
        let purpose = if commands
            .iter()
            .all(|command| matches!(command, AlterCommand::ModifySetting(_)))
        {
            BindPurpose::ModifySettings {
                engine: &before.table.storage.engine,
                before: before.table.storage.clause.as_ref(),
            }
        } else {
            BindPurpose::AlterColumns {
                engine: &before.table.storage.engine,
                needs: required_capabilities(&create),
                before_table: &before.table,
                before_clause: before.table.storage.clause.as_ref(),
                settings_changed: applied.settings_changed,
            }
        };
        def.storage = self.binder.bind(&def, create.storage.as_ref(), purpose)?;
        if let Some(canonical) = &def.storage.clause {
            create.storage = Some(canonical.clone());
        }
        def.storage.database_name = Arc::clone(&before.table.storage.database_name);
        def.storage.table_id = before.table.storage.table_id;
        def.name = before.table.name.clone();
        crate::constraints::link_constraints(snapshot, db, &mut def)?;
        if let CreateTableBody::Columns { constraints, .. } = &mut create.body {
            for (constraint, bound) in constraints
                .iter_mut()
                .filter_map(|constraint| match &mut constraint.kind {
                    TableConstraintKind::ForeignKey(key) => Some(key),
                    _ => None,
                })
                .zip(&def.constraints.foreign_keys)
            {
                constraint.references = bound.parent.clone();
                constraint.referenced_uuid = bound.parent_uuid;
                constraint.referenced_columns = bound.parent_columns.clone();
            }
        }
        def.storage.metadata_revision = new_uuid()?;
        let sql = format!(
            "{}\n-- revision: {}\n",
            format_create_table(&create, Layout::MultiLine),
            uuid_text(def.storage.metadata_revision)
        );
        Ok(ColumnCommandsPlan {
            def,
            changes: applied.changes,
            texts: applied.texts,
            sql,
        })
    }

    pub fn plan_column_commands(
        &self,
        db: DatabaseId,
        name: &str,
        commands: &[AlterCommand],
    ) -> Result<ColumnCommandsPlan> {
        let snapshot = self.plain_snapshot();
        let entry = snapshot
            .state
            .tables
            .get(&(db, name.to_ascii_lowercase()))
            .ok_or_else(|| Error::new(ErrorCode::UnknownTable, format!("Unknown table {name}")))?;
        self.plan_columns(&snapshot, db, entry, commands)
    }

    pub fn alter_columns(
        &self,
        db: DatabaseId,
        name: &str,
        commands: &[AlterCommand],
        prepare: impl FnOnce(&TableDef, &ColumnCommandsPlan) -> Result<()>,
    ) -> Result<TableDef> {
        let _guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let database = Self::database_name(&snapshot, db)?;
        let key = (db, name.to_ascii_lowercase());
        let entry =
            snapshot.state.tables.get(&key).ok_or_else(|| {
                Error::new(ErrorCode::UnknownTable, format!("Unknown table {name}"))
            })?;
        let mut plan = self.plan_columns(&snapshot, db, entry, commands)?;
        let (added_sequences, renamed_sequences, dropped_sequences) =
            reconcile_altered_owned_sequences(
                &snapshot,
                db,
                &entry.table,
                &mut plan,
                |seq_uuid| self.validate_new_uuid(&snapshot, seq_uuid),
            )?;
        if let Err(error) = prepare(&entry.table, &plan) {
            let _ = self.prepare();
            return Err(error);
        }
        for seq in &added_sequences {
            self.files
                .assign_path_owner(&table_data_path(seq.uuid), &encode_filename(&database))?;
            let seq_sql =
                format_create_sequence(&seq.to_create_ast(None, false, true), Layout::MultiLine);
            let _ = write_atomic(&*self.files, &sequence_path(&database, &seq.name), &seq_sql)?;
        }
        for seq in &renamed_sequences {
            let seq_sql =
                format_create_sequence(&seq.to_create_ast(None, false, true), Layout::MultiLine);
            let _ = write_atomic(&*self.files, &sequence_path(&database, &seq.name), &seq_sql)?;
        }
        let sync_error = match write_atomic(
            &*self.files,
            &object_path(&database, &entry.table.name),
            &plan.sql,
        ) {
            Ok(error) => error,
            Err(error) => {
                let _ = self.prepare();
                return Err(error);
            }
        };
        let def = plan.def;
        let due = now() + if self.root.is_none() { 0 } else { DROP_DELAY };
        let mut dropped_markers = Vec::new();
        for seq in &dropped_sequences {
            let marker = format!("metadata_dropped/{}.{due}.sql", uuid_text(seq.uuid));
            let _ = self.rename_metadata(&sequence_path(&database, &seq.name), &marker);
            dropped_markers.push((seq.uuid, marker));
        }
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state.tables.insert(
                key,
                Entry {
                    table: Arc::new(def.clone()),
                    sql: Arc::from(plan.sql),
                },
            );
            for seq in dropped_sequences {
                state.sequences.remove(&(db, seq.name.to_ascii_lowercase()));
            }
            for seq in added_sequences {
                state
                    .sequences
                    .insert((db, seq.name.to_ascii_lowercase()), Arc::new(seq));
            }
            for seq in renamed_sequences {
                state
                    .sequences
                    .insert((db, seq.name.to_ascii_lowercase()), Arc::new(seq));
            }
            state.version += 1;
        }
        for (seq_uuid, marker) in dropped_markers {
            SequenceStateStore::of(&*self.files).remove(seq_uuid, None);
            self.retire(seq_uuid, marker, due);
        }
        self.prepare()?;
        sync_error.map_or(Ok(def), Err)
    }
}

pub(crate) struct ColumnTypes<'a> {
    pub inference: Option<&'a dyn ColumnTypeInference>,
}

impl ColumnTypes<'_> {
    pub fn of(&self, column: &coordinator_sql::ColumnDef) -> Result<DataType> {
        let mut column = column.clone();
        if column.type_name.is_some() {
            column.constraints.retain(|constraint| {
                matches!(
                    constraint.kind,
                    ColumnConstraintKind::Null
                        | ColumnConstraintKind::NotNull
                        | ColumnConstraintKind::Default(coordinator_sql::DefaultValue::Literal(
                            coordinator_sql::Literal::Null
                        ))
                )
            });
        }
        let sql = format!(
            "CREATE TABLE t({})",
            coordinator_sql::format_column_def(&column)
        );
        let ast = parse(&sql)?;
        let [Statement::CreateTable(create)] = ast.statements.as_slice() else {
            return Err(Error::internal("Invalid column"));
        };
        Ok(table_def_from_ast(create, self.inference)?
            .columns
            .remove(0)
            .data_type)
    }
}

/** Pick a unique sequence name in `db` starting from `base`, avoiding `extra_taken`. */
pub(crate) fn allocate_unique_sequence_name(
    snapshot: &CatalogSnapshot,
    db: DatabaseId,
    base: &str,
    extra_taken: &BTreeSet<String>,
) -> Result<String> {
    let mut candidate = base.to_owned();
    let mut suffix = 1u64;
    loop {
        let lower = candidate.to_ascii_lowercase();
        let exists =
            extra_taken.contains(&lower) || snapshot.sequence_in(db, &candidate)?.is_some();
        if !exists {
            return Ok(candidate);
        }
        candidate = format!("{base}_{suffix}");
        suffix += 1;
    }
}

/**
 * Normalize `SERIAL`/`SMALLSERIAL`/`BIGSERIAL` and attach `sequence_name`/`sequence_uuid`
 * metadata to every identity column in `create`, returning the new owned [`SequenceDef`]s
 * to publish alongside the table.
 */
pub(crate) fn prepare_owned_sequences_for_table(
    snapshot: &CatalogSnapshot,
    db: DatabaseId,
    _database_name: &str,
    table_uuid: u128,
    create: &mut CreateTable,
    def: &mut TableDef,
    validate_uuid: impl Fn(u128) -> Result<()>,
) -> Result<Vec<SequenceDef>> {
    let mut created = Vec::new();
    let mut taken_names = BTreeSet::new();
    let mut taken_uuids = BTreeSet::new();

    for col in &mut def.columns {
        let Some(identity) = col.identity.as_mut() else {
            continue;
        };
        // If replicated DDL/bootstrap already provided a UUID and that sequence already exists, reuse it.
        if identity.sequence_uuid != 0
            && let Some(existing) = snapshot.sequence_by_uuid(identity.sequence_uuid)
        {
            identity.sequence_name = existing.name.clone();
            continue;
        }
        let seq_name = if !identity.sequence_name.is_empty()
            && !taken_names.contains(&identity.sequence_name.to_ascii_lowercase())
            && snapshot.sequence_in(db, &identity.sequence_name)?.is_none()
        {
            identity.sequence_name.clone()
        } else {
            let base = format!("{}_{}_seq", def.name, col.name);
            allocate_unique_sequence_name(snapshot, db, &base, &taken_names)?
        };
        let seq_uuid = if identity.sequence_uuid != 0 {
            identity.sequence_uuid
        } else {
            new_uuid()?
        };
        if !taken_uuids.insert(seq_uuid) {
            return Err(Error::format("Duplicate owned sequence UUID"));
        }
        validate_uuid(seq_uuid)?;
        let seq_def = SequenceDef::from_options(
            seq_uuid,
            seq_name.clone(),
            col.data_type.clone(),
            &identity.options,
            Some(table_uuid),
            Some(col.name.clone()),
        )?;
        taken_names.insert(seq_name.to_ascii_lowercase());
        identity.sequence_name = seq_name;
        identity.sequence_uuid = seq_uuid;
        created.push(seq_def);
    }

    embed_identity_metadata_in_create(create, def);
    Ok(created)
}

/** Write normalized identity column metadata (`sequence_name` and `sequence_uuid`) into `create`. */
pub(crate) fn embed_identity_metadata_in_create(create: &mut CreateTable, def: &TableDef) {
    let CreateTableBody::Columns { columns, .. } = &mut create.body else {
        return;
    };
    for (sql_col, def_col) in columns.iter_mut().zip(&def.columns) {
        let Some(identity) = &def_col.identity else {
            continue;
        };
        if sql_col
            .type_name
            .as_deref()
            .and_then(crate::builder::serial_data_type)
            .is_some()
        {
            sql_col.type_name = Some(def_col.data_type.to_string());
        }
        if let Some(existing) = sql_col
            .constraints
            .iter_mut()
            .find_map(|c| match &mut c.kind {
                ColumnConstraintKind::Identity(spec) => Some(spec),
                _ => None,
            })
        {
            existing.sequence_name = Some(identity.sequence_name.clone());
            existing.sequence_uuid = Some(identity.sequence_uuid);
        } else {
            sql_col.constraints.push(ColumnConstraint {
                name: None,
                kind: ColumnConstraintKind::Identity(IdentitySpec {
                    kind: IdentityKind::AutoIncrement,
                    options: SequenceOptions::default(),
                    sequence_name: Some(identity.sequence_name.clone()),
                    sequence_uuid: Some(identity.sequence_uuid),
                }),
            });
        }
    }
}

/**
 * Reconcile owned sequences across an `ALTER TABLE` column alter:
 * - creates new owned sequences for newly added identity/serial columns,
 * - updates `owned_by_column` when an identity column is renamed,
 * - returns dropped owned sequences for dropped columns or removed identity clauses.
 */
pub(crate) fn reconcile_altered_owned_sequences(
    snapshot: &CatalogSnapshot,
    db: DatabaseId,
    before: &TableDef,
    plan: &mut ColumnCommandsPlan,
    validate_uuid: impl Fn(u128) -> Result<()>,
) -> Result<(Vec<SequenceDef>, Vec<SequenceDef>, Vec<SequenceDef>)> {
    let mut added = Vec::new();
    let mut renamed = Vec::new();
    let mut dropped = Vec::new();

    let mut remaining_uuids = BTreeSet::new();
    let mut taken_names = BTreeSet::new();
    let mut needs_rewrite = false;

    for col in &mut plan.def.columns {
        let Some(identity) = col.identity.as_mut() else {
            continue;
        };
        if identity.sequence_uuid == 0 {
            let base = format!("{}_{}_seq", plan.def.name, col.name);
            let seq_name = allocate_unique_sequence_name(snapshot, db, &base, &taken_names)?;
            let seq_uuid = new_uuid()?;
            validate_uuid(seq_uuid)?;
            let seq_def = SequenceDef::from_options(
                seq_uuid,
                seq_name.clone(),
                col.data_type.clone(),
                &identity.options,
                Some(before.storage.table_id),
                Some(col.name.clone()),
            )?;
            taken_names.insert(seq_name.to_ascii_lowercase());
            identity.sequence_name = seq_name;
            identity.sequence_uuid = seq_uuid;
            remaining_uuids.insert(seq_uuid);
            added.push(seq_def);
            needs_rewrite = true;
        } else {
            remaining_uuids.insert(identity.sequence_uuid);
            if let Some(existing) = snapshot.sequence_by_uuid(identity.sequence_uuid)
                && existing.owned_by_column.as_deref() != Some(col.name.as_str())
            {
                let mut updated = existing.clone();
                updated.owned_by_column = Some(col.name.clone());
                renamed.push(updated);
            }
        }
    }

    for old_col in &before.columns {
        if let Some(old_id) = &old_col.identity
            && old_id.sequence_uuid != 0
            && !remaining_uuids.contains(&old_id.sequence_uuid)
            && let Some(seq) = snapshot.sequence_by_uuid(old_id.sequence_uuid)
        {
            dropped.push(seq.clone());
        }
    }

    if needs_rewrite {
        let ast = parse(&plan.sql)?;
        if let [Statement::CreateTable(create)] = ast.statements.as_slice() {
            let mut create = (**create).clone();
            embed_identity_metadata_in_create(&mut create, &plan.def);
            plan.sql = format!(
                "{}\n-- revision: {}\n",
                format_create_table(&create, Layout::MultiLine),
                uuid_text(plan.def.storage.metadata_revision)
            );
        }
    }

    Ok((added, renamed, dropped))
}
