/*! Persistent table and view rename DDL and view cycle validation on [`AtomicCatalog`]. */

use super::AtomicCatalog;
use super::persistence::{
    db_dir, format_mv_metadata_file, object_path, sequence_path, trigger_path, write_atomic,
};
use super::snapshot::CatalogSnapshot;
use super::state::Entry;
use crate::{Catalog, MaterializedViewKind, SequenceDef, TriggerDef, ViewDef};
use coordinator_sql::{
    Layout, QualifiedName, Statement, format_create_materialized_view, format_create_sequence,
    format_create_view, parse,
};
use coordinator_types::{DatabaseId, Error, ErrorCode, Result};
use std::collections::BTreeSet;
use std::sync::Arc;

impl AtomicCatalog {
    pub fn rename_table(
        &self,
        from_db: DatabaseId,
        from: &str,
        to_db: DatabaseId,
        to: &str,
    ) -> Result<()> {
        self.rename_table_with_validation(from_db, from, to_db, to, |_, _| Ok(()))
    }

    /**
     * Rename under the catalog lock after the engine validates the proposed view
     * snapshot. Validation runs before any metadata publication; it may only read
     * that snapshot and must not start another catalog change.
     *
     * # Errors
     *
     * The ordinary rename errors and the engine's validation error. A validation
     * failure preserves the original metadata path, name, and UUID.
     */
    pub fn rename_table_with_validation(
        &self,
        from_db: DatabaseId,
        from: &str,
        to_db: DatabaseId,
        to: &str,
        validate: impl FnOnce(&CatalogSnapshot, &ViewDef) -> Result<()>,
    ) -> Result<()> {
        let _guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let from_database = Self::database_name(&snapshot, from_db)?;
        let to_database = Self::database_name(&snapshot, to_db)?;
        let source = (from_db, from.to_ascii_lowercase());
        let target = (to_db, to.to_ascii_lowercase());
        if snapshot.table_in(to_db, to)?.is_some()
            || snapshot.view_in(to_db, to)?.is_some()
            || snapshot.materialized_view_in(to_db, to)?.is_some()
        {
            return Err(Error::new(
                ErrorCode::ObjectAlreadyExists,
                "Rename target already exists",
            ));
        }
        if let Some(entry) = snapshot.state.tables.get(&source) {
            let renamed_uuid = entry.table.storage.table_id;
            struct PreparedTriggerRename {
                old_key: (DatabaseId, String),
                old_db_name: String,
                old_name: String,
                updated: TriggerDef,
                meta_sql: String,
            }
            let mut prepared_triggers: Vec<PreparedTriggerRename> = Vec::new();
            for trig in snapshot.state.triggers_on_table(renamed_uuid) {
                if from_db != to_db
                    && snapshot
                        .state
                        .triggers
                        .contains_key(&(to_db, trig.name.to_ascii_lowercase()))
                {
                    return Err(Error::new(
                        ErrorCode::ObjectAlreadyExists,
                        format!(
                            "Cannot rename table to {to_database}.{to}: trigger {} already exists in database {to_database}",
                            trig.name
                        ),
                    ));
                }
                let old_db_name = Self::database_name(&snapshot, trig.db)?;
                let updated = trig.with_renamed_table(to_db, to.into())?;
                let meta_sql = updated.metadata_sql(Some(&to_database))?;
                prepared_triggers.push(PreparedTriggerRename {
                    old_key: (trig.db, trig.name.to_ascii_lowercase()),
                    old_db_name,
                    old_name: trig.name.clone(),
                    updated,
                    meta_sql,
                });
            }
            struct PreparedSequenceMove {
                old_key: (DatabaseId, String),
                new_key: (DatabaseId, String),
                seq: SequenceDef,
                meta_sql: String,
            }
            let mut prepared_sequences: Vec<PreparedSequenceMove> = Vec::new();
            if from_db != to_db {
                for (seq_key, seq) in snapshot.state.sequences.iter() {
                    if seq.owned_by_table_uuid == Some(renamed_uuid) && seq_key.0 == from_db {
                        let new_key = (to_db, seq.name.to_ascii_lowercase());
                        if snapshot.state.sequences.contains_key(&new_key) {
                            return Err(Error::new(
                                ErrorCode::ObjectAlreadyExists,
                                format!(
                                    "Cannot rename table to {to_database}.{to}: owned sequence {} already exists in database {to_database}",
                                    seq.name
                                ),
                            ));
                        }
                        let seq_ast = seq.to_create_ast(None, false, true);
                        let meta_sql = format_create_sequence(&seq_ast, Layout::MultiLine);
                        prepared_sequences.push(PreparedSequenceMove {
                            old_key: seq_key.clone(),
                            new_key,
                            seq: (**seq).clone(),
                            meta_sql,
                        });
                    }
                }
            }
            let mut sync_error = self.rename_metadata(
                &object_path(&from_database, &entry.table.name),
                &object_path(&to_database, to),
            )?;
            // Write updated owned sequence files in `to_db` before removing old copies in `from_db`.
            if !prepared_sequences.is_empty() {
                let _ = self
                    .files
                    .create_dir(&format!("{}/sequences", db_dir(&to_database)));
                let old_seq_dir = format!("{}/sequences", db_dir(&from_database));
                for item in &prepared_sequences {
                    let err = write_atomic(
                        &*self.files,
                        &sequence_path(&to_database, &item.seq.name),
                        &item.meta_sql,
                    )?;
                    if sync_error.is_none() {
                        sync_error = err;
                    }
                    let _ = self
                        .files
                        .remove_file(&sequence_path(&from_database, &item.seq.name));
                }
                if sync_error.is_none() {
                    sync_error = self.files.sync_dir(&old_seq_dir).err();
                }
            }
            // Write updated trigger files before removing old cross-DB copies so a crash or
            // write failure never destroys the only durable copy of a trigger.
            if !prepared_triggers.is_empty() && from_db != to_db {
                let _ = self
                    .files
                    .create_dir(&format!("{}/triggers", db_dir(&to_database)));
            }
            let mut trigger_write_err: Option<Error> = None;
            for item in &prepared_triggers {
                match write_atomic(
                    &*self.files,
                    &trigger_path(&to_database, &item.updated.name),
                    &item.meta_sql,
                ) {
                    Ok(err) => {
                        if sync_error.is_none() {
                            sync_error = err;
                        }
                        if from_db != to_db {
                            let old_dir = format!("{}/triggers", db_dir(&item.old_db_name));
                            if let Err(err) = self
                                .files
                                .remove_file(&trigger_path(&item.old_db_name, &item.old_name))
                            {
                                trigger_write_err.get_or_insert(err);
                            } else if sync_error.is_none() {
                                sync_error = self.files.sync_dir(&old_dir).err();
                            }
                        }
                    }
                    Err(err) => {
                        trigger_write_err.get_or_insert(err);
                    }
                }
            }
            let mut table = (*entry.table).clone();
            table.name = to.into();
            table.storage.database_name = Arc::from(to_database.as_str());
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state.tables.remove(&source);
            state.tables.insert(
                target,
                Entry {
                    table: Arc::new(table),
                    sql: Arc::clone(&entry.sql),
                },
            );
            let dependents: Vec<_> = state
                .tables
                .iter()
                .filter(|(_, entry)| {
                    entry
                        .table
                        .constraints
                        .foreign_keys
                        .iter()
                        .any(|key| key.parent_uuid == Some(renamed_uuid))
                })
                .map(|(key, _)| key.clone())
                .collect();
            for key in dependents {
                let dependent = state
                    .tables
                    .get(&key)
                    .expect("dependent collected above")
                    .clone();
                let mut def = (*dependent.table).clone();
                for foreign in &mut def.constraints.foreign_keys {
                    if foreign.parent_uuid == Some(renamed_uuid) {
                        foreign.parent = QualifiedName {
                            schema: Some(to_database.clone()),
                            name: to.into(),
                        };
                    }
                }
                state.tables.insert(
                    key,
                    Entry {
                        table: Arc::new(def),
                        sql: dependent.sql,
                    },
                );
            }
            let dictionary_names: Vec<_> = state
                .dictionaries
                .iter()
                .filter(|(_, definition)| definition.source_uuid == renamed_uuid)
                .map(|(key, _)| key.clone())
                .collect();
            for key in dictionary_names {
                let mut definition = state
                    .dictionaries
                    .get(&key)
                    .expect("dictionary collected above")
                    .as_ref()
                    .clone();
                definition.source = QualifiedName {
                    schema: Some(to_database.clone()),
                    name: to.into(),
                };
                state.dictionaries.insert(key, Arc::new(definition));
            }
            let mv_keys: Vec<_> = state
                .materialized_views
                .iter()
                .filter(|(_, mv)| {
                    mv.target_table_uuid == renamed_uuid
                        || mv.incremental_source_uuid() == Some(renamed_uuid)
                })
                .map(|(key, _)| key.clone())
                .collect();
            if !mv_keys.is_empty() {
                for key in mv_keys {
                    let mut mv = state
                        .materialized_views
                        .get(&key)
                        .expect("mv collected above")
                        .as_ref()
                        .clone();
                    if mv.target_table_uuid == renamed_uuid {
                        mv.target_db = to_db;
                        mv.target_table = to.into();
                        if !mv.owns_inner_table
                            && let Ok(mut ast) = crate::parse_mv(&mv)
                        {
                            ast.to = Some(QualifiedName {
                                schema: Some(to_database.clone()),
                                name: to.into(),
                            });
                            mv.sql = format_create_materialized_view(&ast, None, Layout::OneLine);
                            let mv_db_name = state
                                .database_ids
                                .get(&mv.db)
                                .map(|&i| state.databases[i].name.clone())
                                .unwrap_or_default();
                            let mut meta = ast;
                            meta.name.name = "_".into();
                            let _ = write_atomic(
                                &*self.files,
                                &object_path(&mv_db_name, &mv.name),
                                &format_mv_metadata_file(&meta, &mv.definer),
                            );
                        }
                    }
                    if let MaterializedViewKind::Incremental {
                        source_db,
                        source_table,
                        source_table_uuid,
                    } = &mut mv.kind
                        && *source_table_uuid == Some(renamed_uuid)
                    {
                        *source_db = Some(to_db);
                        *source_table = Some(to.into());
                    }
                    state.materialized_views.insert(key, Arc::new(mv));
                }
                state.rebuild_mv_index();
            }
            if !prepared_sequences.is_empty() {
                for item in prepared_sequences {
                    state.sequences.remove(&item.old_key);
                    state.sequences.insert(item.new_key, Arc::new(item.seq));
                }
            }
            if !prepared_triggers.is_empty() {
                for item in prepared_triggers {
                    state.triggers.remove(&item.old_key);
                    let new_key = (to_db, item.updated.name.to_ascii_lowercase());
                    state.triggers.insert(new_key, Arc::new(item.updated));
                }
                state.rebuild_trigger_index();
            }
            state.version += 1;
            return trigger_write_err.or(sync_error).map_or(Ok(()), Err);
        }
        let view =
            snapshot.state.views.get(&source).ok_or_else(|| {
                Error::new(ErrorCode::UnknownTable, format!("Unknown table {from}"))
            })?;
        let from_path = object_path(&from_database, &view.name);
        let mut ast = parse(&view.sql)?;
        let Statement::CreateView(create) = &mut ast.statements[0] else {
            return Err(Error::format("Invalid view metadata"));
        };
        // Rename changes identity in the path, not the query's lexical database.
        create.name.name = to.into();
        let view = Arc::new(ViewDef {
            uuid: view.uuid,
            name: to.into(),
            sql: format_create_view(create, None, Layout::OneLine),
        });
        Self::validate_view_rename(&snapshot, &view, &source, &target)?;
        let mut proposed = snapshot.clone();
        let state = Arc::make_mut(&mut proposed.state);
        state.views.remove(&source);
        state.views.insert(target.clone(), Arc::clone(&view));
        validate(&proposed, &view)?;
        let sync_error = self.rename_metadata(&from_path, &object_path(&to_database, to))?;
        let mut state = self
            .shared
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = Arc::make_mut(&mut state);
        state.views.remove(&source);
        state.views.insert(target, view);
        state.version += 1;
        sync_error.map_or(Ok(()), Err)
    }

    /**
     * Reject a new dependency cycle before publishing a renamed view. Missing tables
     * remain legal: native RENAME also permits a view whose source was dropped.
     * Only the new target can close a cycle; scan every reachable definite FROM
     * reference rather than stopping at an unrelated missing source. The caller
     * holds the DDL lock throughout validation and metadata publication.
     */
    pub(crate) fn validate_view_rename(
        snapshot: &CatalogSnapshot,
        view: &ViewDef,
        source: &(DatabaseId, String),
        target: &(DatabaseId, String),
    ) -> Result<()> {
        let mut pending = vec![view];
        let mut visited = BTreeSet::from([view.uuid]);
        while let Some(current) = pending.pop() {
            for reference in crate::show_create::view_table_references(current)? {
                let Some(database) = reference
                    .schema
                    .as_deref()
                    .and_then(|name| snapshot.resolve_database(name))
                else {
                    continue;
                };
                let key = (database, reference.name.to_ascii_lowercase());
                if &key == target {
                    return Err(Error::new(
                        ErrorCode::CircularReference,
                        format!("view {} is circularly defined", view.name),
                    ));
                }
                if &key != source
                    && let Some(dependency) = snapshot.view_in(database, &reference.name)?
                    && visited.insert(dependency.uuid)
                {
                    pending.push(dependency);
                }
            }
        }
        Ok(())
    }
}
