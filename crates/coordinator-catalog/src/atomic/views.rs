/*! Persistent view and materialized view DDL on [`AtomicCatalog`]. */

use super::AtomicCatalog;
use super::persistence::{DROP_DELAY, format_mv_metadata_file, now, object_path, write_atomic};
use crate::{Catalog, MaterializedViewDef, MaterializedViewKind, ViewDef};
use coordinator_sql::{
    CreateMaterializedView, CreateView, Layout, QualifiedName, format_create_materialized_view,
    format_create_view,
};
use coordinator_types::{DatabaseId, Error, ErrorCode, Result, new_uuid, uuid_text};
use std::sync::Arc;

impl AtomicCatalog {
    /**
     * Publish a view in `db` with the creation-session database `home_database`.
     * Metadata uses `CREATE VIEW home_database._ UUID ...`: the path and UUID identify
     * the object, while the header schema is its immutable lexical resolution context.
     * This context is not eagerly resolved; constant views survive its database's drop.
     *
     * # Errors
     *
     * Catalog, UUID collision and metadata I/O errors retain their permanent codes.
     */
    pub fn create_view(
        &self,
        db: DatabaseId,
        create: &CreateView,
        home_database: &str,
    ) -> Result<()> {
        let _guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let database = Self::database_name(&snapshot, db)?;
        if snapshot.table_in(db, &create.name.name)?.is_some()
            || snapshot
                .materialized_view_in(db, &create.name.name)?
                .is_some()
        {
            return if create.if_not_exists {
                Ok(())
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    "Object already exists",
                ))
            };
        }
        let existing_view = snapshot.view_in(db, &create.name.name)?;
        if existing_view.is_some() && !create.or_replace {
            return if create.if_not_exists {
                Ok(())
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    "Object already exists",
                ))
            };
        }
        let uuid = if let Some(old) = existing_view {
            if let Some(requested) = create.uuid {
                if requested != old.uuid {
                    self.validate_new_uuid(&snapshot, requested)?;
                }
                requested
            } else {
                old.uuid
            }
        } else {
            let uuid = create.uuid.map_or_else(new_uuid, Ok)?;
            self.validate_new_uuid(&snapshot, uuid)?;
            uuid
        };
        let mut metadata = create.clone();
        metadata.name = QualifiedName {
            schema: Some(home_database.to_string()),
            name: "_".into(),
        };
        metadata.uuid = Some(uuid);
        metadata.or_replace = false;
        metadata.if_not_exists = false;
        let new_path = object_path(&database, &create.name.name);
        if let Some(old) = existing_view
            && old.name != create.name.name
        {
            let old_path = object_path(&database, &old.name);
            let _ = self.files.rename(&old_path, &new_path);
        }
        let sync_error = write_atomic(
            &*self.files,
            &new_path,
            &format_create_view(&metadata, None, Layout::MultiLine),
        )?;
        let mut original = create.clone();
        original.name.schema = Some(home_database.to_string());
        original.uuid = Some(uuid);
        original.or_replace = false;
        original.if_not_exists = false;
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state.views.insert(
                (db, create.name.name.to_ascii_lowercase()),
                Arc::new(ViewDef {
                    uuid,
                    name: create.name.name.clone(),
                    sql: format_create_view(&original, None, Layout::OneLine),
                }),
            );
            state.version += 1;
        }
        sync_error.map_or(Ok(()), Err)
    }

    /**
     * Publish a materialized view in `db`. Returns `Ok(Some(replaced_old_mv))` when
     * `create.or_replace` replaced an existing materialized view, or `Ok(None)` otherwise.
     *
     * # Errors
     *
     * Catalog, UUID collision, and metadata I/O errors retain their permanent codes.
     */
    pub fn create_materialized_view(
        &self,
        db: DatabaseId,
        create: &CreateMaterializedView,
        mut def: MaterializedViewDef,
        home_database: &str,
    ) -> Result<Option<MaterializedViewDef>> {
        let _guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let database = Self::database_name(&snapshot, db)?;
        if snapshot.table_in(db, &create.name.name)?.is_some()
            || snapshot.view_in(db, &create.name.name)?.is_some()
        {
            return if create.if_not_exists {
                Ok(None)
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    "Object already exists",
                ))
            };
        }
        let existing_mv = snapshot.materialized_view_in(db, &create.name.name)?;
        if existing_mv.is_some() && !create.or_replace {
            return if create.if_not_exists {
                Ok(None)
            } else {
                Err(Error::new(
                    ErrorCode::ObjectAlreadyExists,
                    "Object already exists",
                ))
            };
        }
        let uuid = if let Some(old) = existing_mv {
            if let Some(requested) = create.uuid {
                if requested != old.uuid {
                    self.validate_new_uuid(&snapshot, requested)?;
                }
                requested
            } else {
                old.uuid
            }
        } else {
            let uuid = if def.uuid != 0 {
                def.uuid
            } else {
                create.uuid.map_or_else(new_uuid, Ok)?
            };
            self.validate_new_uuid(&snapshot, uuid)?;
            uuid
        };
        def.uuid = uuid;
        def.db = db;
        let mut metadata = create.clone();
        metadata.name = QualifiedName {
            schema: Some(home_database.to_string()),
            name: "_".into(),
        };
        metadata.uuid = Some(uuid);
        metadata.inner_uuid = def.owns_inner_table.then_some(def.target_table_uuid);
        metadata.or_replace = false;
        metadata.if_not_exists = false;
        metadata.populate = false;
        let mut original = metadata.clone();
        original.name.name = create.name.name.clone();
        def.sql = format_create_materialized_view(&original, None, Layout::OneLine);
        let file_text = format_mv_metadata_file(&metadata, &def.definer);
        let new_path = object_path(&database, &create.name.name);
        if let Some(old) = existing_mv
            && old.name != create.name.name
        {
            let old_path = object_path(&database, &old.name);
            let _ = self.files.rename(&old_path, &new_path);
        }
        let sync_error = write_atomic(&*self.files, &new_path, &file_text)?;
        let replaced = existing_mv.cloned();
        let new_target_table = def.target_table.clone();
        let new_target_uuid = def.target_table_uuid;
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state
                .materialized_views
                .insert((db, create.name.name.to_ascii_lowercase()), Arc::new(def));
            if let Some(old) = &replaced
                && old.target_table_uuid != new_target_uuid
            {
                let downstream: Vec<(DatabaseId, String)> = state
                    .materialized_views
                    .iter()
                    .filter(|(_, mv)| mv.incremental_source_uuid() == Some(old.target_table_uuid))
                    .map(|(k, _)| k.clone())
                    .collect();
                for dkey in downstream {
                    let mut dmv = state
                        .materialized_views
                        .get(&dkey)
                        .expect("collected downstream MV")
                        .as_ref()
                        .clone();
                    if let MaterializedViewKind::Incremental {
                        source_table,
                        source_table_uuid,
                        ..
                    } = &mut dmv.kind
                    {
                        *source_table = Some(new_target_table.clone());
                        *source_table_uuid = Some(new_target_uuid);
                    }
                    state.materialized_views.insert(dkey, Arc::new(dmv));
                }
            }
            state.rebuild_mv_index();
            state.version += 1;
        }
        sync_error.map_or(Ok(replaced), Err)
    }

    /**
     * Atomically switch an owned materialized view to a freshly populated staging inner table
     * `(new_target_table, new_target_uuid)`. Readers pinned to the previous snapshot continue
     * reading the old table without blocking.
     *
     * # Errors
     *
     * `UNKNOWN_VIEW` when the materialized view no longer exists, or metadata I/O errors.
     */
    pub fn swap_materialized_view_target(
        &self,
        db: DatabaseId,
        name: &str,
        new_target_table: String,
        new_target_uuid: u128,
    ) -> Result<MaterializedViewDef> {
        let _guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let database = Self::database_name(&snapshot, db)?;
        let key = (db, name.to_ascii_lowercase());
        let old = snapshot
            .state
            .materialized_views
            .get(&key)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::UnknownView,
                    format!("Unknown materialized view {database}.{name}"),
                )
            })?
            .as_ref()
            .clone();
        let old_target_uuid = old.target_table_uuid;
        let mut ast = crate::parse_mv(&old)?;
        ast.inner_uuid = Some(new_target_uuid);
        let mut metadata = ast.clone();
        metadata.name.name = "_".into();
        metadata.uuid = Some(old.uuid);
        metadata.or_replace = false;
        metadata.if_not_exists = false;
        metadata.populate = false;
        let file_text = format_mv_metadata_file(&metadata, &old.definer);
        let sync_error =
            write_atomic(&*self.files, &object_path(&database, &old.name), &file_text)?;
        let mut updated = old.clone();
        updated.target_table = new_target_table.clone();
        updated.target_table_uuid = new_target_uuid;
        updated.sql = format_create_materialized_view(&ast, None, Layout::OneLine);
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state
                .materialized_views
                .insert(key, Arc::new(updated.clone()));
            // Update any downstream incremental MV whose source was the old inner table.
            let downstream: Vec<(DatabaseId, String)> = state
                .materialized_views
                .iter()
                .filter(|(_, mv)| mv.incremental_source_uuid() == Some(old_target_uuid))
                .map(|(k, _)| k.clone())
                .collect();
            for dkey in downstream {
                let mut dmv = state
                    .materialized_views
                    .get(&dkey)
                    .expect("collected downstream MV")
                    .as_ref()
                    .clone();
                if let MaterializedViewKind::Incremental {
                    source_table,
                    source_table_uuid,
                    ..
                } = &mut dmv.kind
                {
                    *source_table = Some(new_target_table.clone());
                    *source_table_uuid = Some(new_target_uuid);
                }
                state.materialized_views.insert(dkey, Arc::new(dmv));
            }
            state.rebuild_mv_index();
            state.version += 1;
        }
        sync_error.map_or(Ok(old), Err)
    }

    /**
     * Drop a materialized view and, if it owns a hidden `.inner_id.<uuid>` table, atomically
     * drop that inner table under the same DDL lock.
     */
    pub fn drop_materialized_view(
        &self,
        db: DatabaseId,
        name: &str,
        if_exists: bool,
        sync: bool,
    ) -> Result<Option<MaterializedViewDef>> {
        let guard = self
            .shared
            .ddl
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.prepare()?;
        let snapshot = self.plain_snapshot();
        let database = Self::database_name(&snapshot, db)?;
        let key = (db, name.to_ascii_lowercase());
        let Some(mv) = snapshot.state.materialized_views.get(&key).cloned() else {
            return if if_exists {
                Ok(None)
            } else {
                Err(Error::new(
                    ErrorCode::UnknownView,
                    format!("Unknown materialized view {database}.{name}"),
                ))
            };
        };
        let due = now()
            + if sync || self.root.is_none() {
                0
            } else {
                DROP_DELAY
            };
        let mv_marker = format!("metadata_dropped/{}.{due}.sql", uuid_text(mv.uuid));
        let inner_entry = if mv.owns_inner_table {
            let inner_key = (mv.target_db, mv.target_table.to_ascii_lowercase());
            let entry = snapshot.state.tables.get(&inner_key).cloned();
            if let Some(entry) = &entry {
                self.binder.table_dropping(&self.files, &entry.table)?;
            }
            entry
        } else {
            None
        };
        let sync_error = self.rename_metadata(&object_path(&database, &mv.name), &mv_marker)?;
        let mut inner_retire: Option<(u128, String, String)> = None;
        if let Some(entry) = &inner_entry {
            let inner_db_name = Self::database_name(&snapshot, mv.target_db)?;
            let inner_uuid = entry.table.storage.table_id;
            let inner_marker = format!("metadata_dropped/{}.{due}.sql", uuid_text(inner_uuid));
            let _ = self.rename_metadata(
                &object_path(&inner_db_name, &entry.table.name),
                &inner_marker,
            );
            inner_retire = Some((inner_uuid, inner_marker, entry.table.storage.engine.clone()));
        }
        {
            let mut state = self
                .shared
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let state = Arc::make_mut(&mut state);
            state.materialized_views.remove(&key);
            if let Some(entry) = &inner_entry {
                state
                    .tables
                    .remove(&(mv.target_db, entry.table.name.to_ascii_lowercase()));
            }
            state.rebuild_mv_index();
            state.version += 1;
        }
        let mut wait_uuids = vec![mv.uuid];
        self.retire(mv.uuid, mv_marker, due);
        if let Some((inner_uuid, inner_marker, engine)) = inner_retire {
            self.binder.table_gone(&*self.files, inner_uuid, &engine);
            self.retire(inner_uuid, inner_marker, due);
            wait_uuids.push(inner_uuid);
        }
        drop(guard);
        if sync && sync_error.is_none() {
            self.wait_dropped(&wait_uuids)?;
        }
        sync_error.map_or(Ok(Some((*mv).clone())), Err)
    }
}
