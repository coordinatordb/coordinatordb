#![allow(dead_code)]
/*! Shared helpers for integration tests that inspect UUID-addressed table files inside `<db>-head.cdb` / `<db>-data-N.cdb`. */

use coordinator_engine::Engine;
use coordinator_files::{DatabaseDir, FileStore};
use std::path::{Path, PathBuf};

/** A virtual path inside a `DatabaseDir` container (`<db>-head.cdb` / `<db>-data-N.cdb`). */
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct StorePath {
    pub database: PathBuf,
    pub rel: String,
}

impl StorePath {
    pub fn new(database: &Path, rel: impl Into<String>) -> Self {
        Self {
            database: database.to_path_buf(),
            rel: rel.into(),
        }
    }

    pub fn join(&self, child: impl AsRef<str>) -> Self {
        let child = child.as_ref();
        let rel = if self.rel.is_empty() {
            child.to_owned()
        } else {
            format!("{}/{child}", self.rel)
        };
        Self {
            database: self.database.clone(),
            rel,
        }
    }

    pub fn file_name(&self) -> Option<&str> {
        self.rel.rsplit('/').next().filter(|s| !s.is_empty())
    }

    pub fn parent(&self) -> Option<Self> {
        if self.rel.is_empty() {
            return None;
        }
        let parent = self.rel.rsplit_once('/').map_or("", |(p, _)| p);
        Some(Self {
            database: self.database.clone(),
            rel: parent.to_owned(),
        })
    }

    pub fn with_file_name(&self, name: &str) -> Self {
        match self.rel.rsplit_once('/') {
            Some((parent, _)) => Self {
                database: self.database.clone(),
                rel: format!("{parent}/{name}"),
            },
            None => Self {
                database: self.database.clone(),
                rel: name.to_owned(),
            },
        }
    }

    pub fn ino(&self) -> u64 {
        DatabaseDir::open(&self.database)
            .ok()
            .and_then(|db| db.inode_id(&self.rel))
            .unwrap_or_else(|| panic!("missing inode for {:?}", self))
    }

    pub fn exists(&self) -> bool {
        DatabaseDir::open(&self.database)
            .and_then(|db| db.exists(&self.rel))
            .unwrap_or(false)
    }

    pub fn is_dir(&self) -> bool {
        DatabaseDir::open(&self.database)
            .and_then(|db| db.is_dir(&self.rel))
            .unwrap_or(false)
    }

    pub fn is_file(&self) -> bool {
        self.exists() && !self.is_dir()
    }

    pub fn list(&self) -> Vec<String> {
        DatabaseDir::open(&self.database)
            .and_then(|db| db.list(&self.rel))
            .unwrap_or_default()
    }

    pub fn list_paths(&self) -> Vec<StorePath> {
        self.list()
            .into_iter()
            .map(|name| self.join(&name))
            .collect()
    }

    pub fn read(&self) -> coordinator_types::Result<Vec<u8>> {
        let db = DatabaseDir::open(&self.database)?;
        let file = db.open_read(&self.rel)?;
        let len = file.len()? as usize;
        let mut buf = vec![0u8; len];
        if len > 0 {
            file.read_exact_at(&mut buf, 0)?;
        }
        Ok(buf)
    }

    pub fn read_to_string(&self) -> coordinator_types::Result<String> {
        let bytes = self.read()?;
        String::from_utf8(bytes).map_err(|e| coordinator_types::Error::format(e.to_string()))
    }

    pub fn write(&self, bytes: &[u8]) -> coordinator_types::Result<()> {
        let db = DatabaseDir::open(&self.database)?;
        if let Some((parent, _)) = self.rel.rsplit_once('/') {
            db.create_dir(parent)?;
        }
        let file = db.create(&self.rel)?;
        file.write_all_at(bytes, 0)?;
        file.sync()?;
        Ok(())
    }

    pub fn set_len(&self, len: u64) -> coordinator_types::Result<()> {
        let db = DatabaseDir::open(&self.database)?;
        let file = db.open(&self.rel)?;
        file.set_len(len)?;
        file.sync()?;
        Ok(())
    }

    pub fn len(&self) -> coordinator_types::Result<u64> {
        let db = DatabaseDir::open(&self.database)?;
        db.open_read(&self.rel)?.len()
    }

    pub fn create_dir(&self) -> coordinator_types::Result<()> {
        let db = DatabaseDir::open(&self.database)?;
        db.create_dir(&self.rel)?;
        db.sync_dir("")?;
        Ok(())
    }

    pub fn remove_file(&self) -> coordinator_types::Result<()> {
        let db = DatabaseDir::open(&self.database)?;
        db.remove_file(&self.rel)?;
        db.sync_dir("")?;
        Ok(())
    }

    pub fn remove_dir(&self) -> coordinator_types::Result<()> {
        let db = DatabaseDir::open(&self.database)?;
        db.remove_dir(&self.rel)?;
        db.sync_dir("")?;
        Ok(())
    }
}

/** UUID virtual directories beneath `store/` inside the database container, in sorted order. */
pub fn table_directories(database: &Path) -> Vec<StorePath> {
    let Ok(db) = DatabaseDir::open(database) else {
        return Vec::new();
    };
    let Ok(prefixes) = db.list("store") else {
        return Vec::new();
    };
    let mut tables = Vec::new();
    for prefix in prefixes {
        let prefix_rel = format!("store/{prefix}");
        if !db.is_dir(&prefix_rel).unwrap_or(false) {
            continue;
        }
        for entry in db.list(&prefix_rel).unwrap_or_default() {
            let rel = format!("{prefix_rel}/{entry}");
            if db.is_dir(&rel).unwrap_or(false) {
                tables.push(StorePath::new(database, rel));
            }
        }
    }
    tables.sort();
    tables
}

/** The UUID virtual data directory of a table in the default database. */
pub fn table_path(db: &mut Box<dyn Engine>, directory: &Path, name: &str) -> StorePath {
    let query = format!(
        "SELECT to_string(uuid) FROM system.table_catalog WHERE database_name = 'default' AND object_name = '{}'",
        name.replace('\'', "''")
    );
    let result = db.query(&query).expect("table UUID");
    assert_eq!(result.rows.len(), 1, "{query}: {:?}", result.rows);
    let uuid =
        std::str::from_utf8(result.rows[0][0].as_bytes().expect("UUID text")).expect("UUID UTF-8");
    StorePath::new(
        directory,
        coordinator_types::table_data_path(
            coordinator_types::parse_uuid(uuid).expect("valid table UUID"),
        ),
    )
}
