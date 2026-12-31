/*! Crash-safe metadata rename/drop intents, deferred deletion GC, and orphan store cleanup. */

use super::AtomicCatalog;
use super::persistence::{db_dir, db_path, decode_filename, now, read_text, write_atomic};
use super::state::{Dropped, Shared};
use crate::{Catalog, SequenceStateStore};
use coordinator_files::FileStore;
use coordinator_sql::{Statement, parse};
use coordinator_types::{Error, Result, parse_uuid, table_data_path, uuid_text};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

impl AtomicCatalog {
    pub(super) fn start_cleanup(&self) {
        if self.root.is_none() {
            return;
        }
        if self.shared.cleanup_started.swap(true, Ordering::AcqRel) {
            return;
        }
        let shared = Arc::downgrade(&self.shared);
        let files = Arc::downgrade(&self.files);
        let _ = std::thread::Builder::new()
            .name("coordinator-dropped-tables".into())
            .spawn(move || {
                loop {
                    std::thread::sleep(std::time::Duration::from_secs(1));
                    let (Some(shared), Some(files)) = (shared.upgrade(), files.upgrade()) else {
                        break;
                    };
                    let _ = collect_dropped(&shared, &*files, now());
                }
            });
    }

    pub(super) fn rename_metadata(&self, from: &str, to: &str) -> Result<Option<Error>> {
        let sync_error = write_atomic(
            &*self.files,
            "metadata_rename.intent",
            &format!("{from}\n{to}\n"),
        )?;
        self.shared
            .metadata_rename_pending
            .store(true, Ordering::Release);
        let finished = self.finish_metadata_rename();
        Ok(sync_error.or_else(|| finished.err()))
    }

    pub(super) fn finish_metadata_rename(&self) -> Result<()> {
        if !self.files.exists("metadata_rename.intent")? {
            if self.shared.metadata_rename_pending.load(Ordering::Acquire) {
                self.files.sync_dir("")?;
            }
            self.shared
                .metadata_rename_pending
                .store(false, Ordering::Release);
            return Ok(());
        }
        self.shared
            .metadata_rename_pending
            .store(true, Ordering::Release);
        let text = read_text(&*self.files, "metadata_rename.intent")?;
        let mut lines = text.lines();
        let from = lines
            .next()
            .ok_or_else(|| Error::format("Invalid metadata rename intent"))?;
        let to = lines
            .next()
            .ok_or_else(|| Error::format("Invalid metadata rename intent"))?;
        if lines.next().is_some() {
            return Err(Error::format("Invalid metadata rename intent"));
        }
        if self.files.exists(from)? {
            if self.files.exists(to)? {
                let source = read_text(&*self.files, from)?;
                let target = read_text(&*self.files, to)?;
                if source != target {
                    return Err(Error::format(
                        "Metadata rename target belongs to another object",
                    ));
                }
                self.files.remove_file(from)?;
            } else {
                self.files.rename_new(from, to)?;
            }
        } else if !self.files.exists(to)? {
            return Err(Error::format("Metadata rename has no source or target"));
        }
        let parent = |path: &str| {
            path.rsplit_once('/')
                .map_or("", |(parent, _)| parent)
                .to_string()
        };
        self.files.sync_dir(&parent(to))?;
        self.files.sync_dir(&parent(from))?;
        self.files.remove_file("metadata_rename.intent")?;
        self.files.sync_dir("")?;
        self.shared
            .metadata_rename_pending
            .store(false, Ordering::Release);
        Ok(())
    }

    pub(crate) fn retire(&self, uuid: u128, marker: String, due: u64) {
        let ready = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&ready);
        self.files
            .snapshots()
            .retire_after_readers(move || flag.store(true, Ordering::Release));
        let mut dropped = self
            .shared
            .dropped
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !dropped.iter().any(|entry| entry.uuid == uuid) {
            dropped.push(Dropped {
                uuid,
                marker,
                due,
                ready,
            });
        }
    }

    pub(crate) fn wait_dropped(&self, uuids: &[u128]) -> Result<()> {
        loop {
            self.collect_dropped()?;
            if !self
                .shared
                .dropped
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .iter()
                .any(|entry| uuids.contains(&entry.uuid))
            {
                return Ok(());
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    pub fn collect_dropped(&self) -> Result<bool> {
        self.collect_dropped_at(now())
    }

    /** Run expired drop cleanup using an explicit clock, without sleeping in lifecycle tests. */
    pub fn collect_dropped_at(&self, epoch_seconds: u64) -> Result<bool> {
        collect_dropped(&self.shared, &*self.files, epoch_seconds)
    }

    /** Finish every durable database-drop decision before allowing a new name to reuse it. */
    pub(super) fn finish_database_drops(&self) -> Result<()> {
        for marker in self.files.list("metadata_dropped")? {
            if !marker.starts_with("database_") || !marker.ends_with(".sql") {
                continue;
            }
            let path = format!("metadata_dropped/{marker}");
            let text = read_text(&*self.files, &path)?;
            let decision = text
                .lines()
                .find_map(|line| line.strip_prefix("-- drop: "))
                .ok_or_else(|| Error::format("Invalid database drop decision"))?;
            let (name, due) = decision
                .rsplit_once(' ')
                .ok_or_else(|| Error::format("Invalid database drop decision"))?;
            let name = decode_filename(name)?;
            let due: u64 = due
                .parse()
                .map_err(|_| Error::format("Invalid database drop time"))?;
            for file in self.files.list(&db_dir(&name))? {
                if !file.ends_with(".sql") {
                    continue;
                }
                let from = format!("{}/{file}", db_dir(&name));
                let sql = read_text(&*self.files, &from)?;
                let ast = parse(&sql)?;
                let uuid = match ast.statements.as_slice() {
                    [Statement::CreateTable(table)] => table.uuid,
                    [Statement::CreateView(view)] => view.uuid,
                    [Statement::CreateMaterializedView(mv)] => mv.uuid,
                    _ => None,
                }
                .ok_or_else(|| Error::format("Dropped metadata has no UUID"))?;
                let target = format!("metadata_dropped/{}.{due}.sql", uuid_text(uuid));
                if self.files.exists(&target)? {
                    if read_text(&*self.files, &target)? != sql {
                        return Err(Error::format(
                            "Database drop target differs from its source",
                        ));
                    }
                    self.files.remove_file(&from)?;
                } else {
                    self.files.rename_new(&from, &target)?;
                }
            }
            let dictionaries = format!("{}/dictionaries", db_dir(&name));
            if self.files.exists(&dictionaries)? {
                for file in self.files.list(&dictionaries)? {
                    if !file.ends_with(".sql") {
                        continue;
                    }
                    let from = format!("{dictionaries}/{file}");
                    let sql = read_text(&*self.files, &from)?;
                    let ast = parse(&sql)?;
                    let [Statement::CreateDictionary(dictionary)] = ast.statements.as_slice()
                    else {
                        return Err(Error::format("Dropped dictionary metadata is invalid"));
                    };
                    let uuid = dictionary
                        .uuid
                        .ok_or_else(|| Error::format("Dropped dictionary metadata has no UUID"))?;
                    let target = format!("metadata_dropped/{}.{due}.sql", uuid_text(uuid));
                    if self.files.exists(&target)? {
                        if read_text(&*self.files, &target)? != sql {
                            return Err(Error::format(
                                "Database drop target differs from its dictionary source",
                            ));
                        }
                        self.files.remove_file(&from)?;
                    } else {
                        self.files.rename_new(&from, &target)?;
                    }
                }
                self.files.remove_dir(&dictionaries)?;
            }
            let sequences = format!("{}/sequences", db_dir(&name));
            if self.files.exists(&sequences)? {
                for file in self.files.list(&sequences)? {
                    if !file.ends_with(".sql") {
                        continue;
                    }
                    let from = format!("{sequences}/{file}");
                    let sql = read_text(&*self.files, &from)?;
                    let ast = parse(&sql)?;
                    let [Statement::CreateSequence(sequence)] = ast.statements.as_slice() else {
                        return Err(Error::format("Dropped sequence metadata is invalid"));
                    };
                    let uuid = sequence
                        .uuid
                        .ok_or_else(|| Error::format("Dropped sequence metadata has no UUID"))?;
                    let target = format!("metadata_dropped/{}.{due}.sql", uuid_text(uuid));
                    if self.files.exists(&target)? {
                        if read_text(&*self.files, &target)? != sql {
                            return Err(Error::format(
                                "Database drop target differs from its sequence source",
                            ));
                        }
                        self.files.remove_file(&from)?;
                    } else {
                        self.files.rename_new(&from, &target)?;
                    }
                }
                self.files.remove_dir(&sequences)?;
            }
            let triggers = format!("{}/triggers", db_dir(&name));
            if self.files.exists(&triggers)? {
                for file in self.files.list(&triggers)? {
                    if !file.ends_with(".sql") {
                        continue;
                    }
                    let from = format!("{triggers}/{file}");
                    let sql = read_text(&*self.files, &from)?;
                    let ast = parse(&sql)?;
                    let [Statement::CreateTrigger(trigger)] = ast.statements.as_slice() else {
                        return Err(Error::format("Dropped trigger metadata is invalid"));
                    };
                    let uuid = trigger
                        .uuid
                        .ok_or_else(|| Error::format("Dropped trigger metadata has no UUID"))?;
                    let target = format!("metadata_dropped/{}.{due}.sql", uuid_text(uuid));
                    if self.files.exists(&target)? {
                        if read_text(&*self.files, &target)? != sql {
                            return Err(Error::format(
                                "Database drop target differs from its trigger source",
                            ));
                        }
                        self.files.remove_file(&from)?;
                    } else {
                        self.files.rename_new(&from, &target)?;
                    }
                }
                self.files.remove_dir(&triggers)?;
            }
            let procedures = format!("{}/procedures", db_dir(&name));
            if self.files.exists(&procedures)? {
                for file in self.files.list(&procedures)? {
                    if !file.ends_with(".sql") {
                        continue;
                    }
                    let from = format!("{procedures}/{file}");
                    let sql = read_text(&*self.files, &from)?;
                    let ast = parse(&sql)?;
                    let [Statement::CreateProcedure(proc_ast)] = ast.statements.as_slice() else {
                        return Err(Error::format("Dropped procedure metadata is invalid"));
                    };
                    let uuid = proc_ast
                        .uuid
                        .ok_or_else(|| Error::format("Dropped procedure metadata has no UUID"))?;
                    let target = format!("metadata_dropped/{}.{due}.sql", uuid_text(uuid));
                    if self.files.exists(&target)? {
                        if read_text(&*self.files, &target)? != sql {
                            return Err(Error::format(
                                "Database drop target differs from its procedure source",
                            ));
                        }
                        self.files.remove_file(&from)?;
                    } else {
                        self.files.rename_new(&from, &target)?;
                    }
                }
                self.files.remove_dir(&procedures)?;
            }
            self.files.sync_dir("metadata_dropped")?;
            self.files.remove_dir(&db_dir(&name))?;
            self.files.remove_file(&db_path(&name))?;
            self.files.sync_dir("metadata")?;
            self.files.remove_file(&path)?;
            self.files.sync_dir("metadata_dropped")?;
        }
        Ok(())
    }

    pub(super) fn load_dropped(&self) -> Result<()> {
        for file in self.files.list("metadata_dropped")? {
            if !file.ends_with(".sql") || file.starts_with("database_") {
                continue;
            }
            let Some((uuid, due)) = file
                .strip_suffix(".sql")
                .and_then(|stem| stem.rsplit_once('.'))
            else {
                return Err(Error::format("Invalid dropped metadata filename"));
            };
            let uuid = parse_uuid(uuid)?;
            if uuid == 0 || self.plain_snapshot().state.contains_uuid(uuid) {
                return Err(Error::format(
                    "Dropped object UUID belongs to a live object",
                ));
            }
            let due: u64 = due
                .parse()
                .map_err(|_| Error::format("Invalid dropped metadata time"))?;
            let path = format!("metadata_dropped/{file}");
            if self
                .shared
                .dropped
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .iter()
                .any(|entry| entry.uuid == uuid)
            {
                continue;
            }
            let sql = read_text(&*self.files, &path)?;
            let ast = parse(&sql)?;
            let engine = match ast.statements.as_slice() {
                [Statement::CreateTable(table)] => table
                    .storage
                    .as_ref()
                    .and_then(|clause| clause.engine.as_ref())
                    .map_or_else(String::new, |engine| engine.name.clone()),
                [Statement::CreateView(_)]
                | [Statement::CreateMaterializedView(_)]
                | [Statement::CreateDictionary(_)]
                | [Statement::CreateSequence(_)]
                | [Statement::CreateTrigger(_)]
                | [Statement::CreateProcedure(_)] => String::new(),
                _ => return Err(Error::format("Invalid dropped metadata")),
            };
            self.binder.table_gone(&*self.files, uuid, &engine);
            self.retire(uuid, path, due);
        }
        Ok(())
    }

    pub(super) fn remove_orphans(&self) -> Result<()> {
        let snapshot = self.plain_snapshot();
        let dropped = self
            .shared
            .dropped
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for prefix in self.files.list("store")? {
            for uuid in self.files.list(&format!("store/{prefix}"))? {
                if let Ok(id) = parse_uuid(&uuid)
                    && snapshot.table_by_uuid(id).is_none()
                    && snapshot.sequence_by_uuid(id).is_none()
                    && !dropped.iter().any(|entry| entry.uuid == id)
                {
                    self.files.remove_dir(&format!("store/{prefix}/{uuid}"))?;
                }
            }
        }
        Ok(())
    }
}

fn collect_dropped(shared: &Shared, files: &dyn FileStore, epoch_seconds: u64) -> Result<bool> {
    let mut dropped = shared
        .dropped
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut at = 0;
    while at < dropped.len() {
        if dropped[at].due > epoch_seconds || !dropped[at].ready.load(Ordering::Acquire) {
            at += 1;
            continue;
        }
        let entry = &dropped[at];
        // A redo decision can be published while an I/O error still prevents its metadata move.
        if !files.exists(&entry.marker)? {
            at += 1;
            continue;
        }
        let path = table_data_path(entry.uuid);
        SequenceStateStore::of(files).remove(entry.uuid, None);
        files.remove_dir(&path)?;
        if let Some((parent, _)) = path.rsplit_once('/')
            && files.is_dir(parent)?
        {
            files.sync_dir(parent)?;
        }
        files.remove_file(&entry.marker)?;
        files.sync_dir("metadata_dropped")?;
        dropped.remove(at);
    }
    Ok(dropped.is_empty())
}
