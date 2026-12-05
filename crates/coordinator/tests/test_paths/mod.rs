#![allow(dead_code)]
/*! Shared helpers for integration tests that inspect UUID-addressed table files. */

use coordinator_engine::Engine;
use std::path::{Path, PathBuf};

/** UUID directories beneath the data directory, in path order. */
pub fn table_directories(database: &Path) -> Vec<PathBuf> {
    let store = database.join("store");
    let Ok(prefixes) = std::fs::read_dir(&store) else {
        return Vec::new();
    };
    let mut tables = Vec::new();
    for prefix in prefixes {
        let prefix = prefix.expect("store prefix");
        if !prefix.path().is_dir() {
            continue;
        }
        for entry in std::fs::read_dir(prefix.path()).expect("UUID prefix directory") {
            let path = entry.expect("UUID table directory").path();
            if path.is_dir() {
                tables.push(path);
            }
        }
    }
    tables.sort();
    tables
}

/** The UUID data directory of a table in the default database. */
pub fn table_path(db: &mut Box<dyn Engine>, directory: &Path, name: &str) -> PathBuf {
    let query = format!(
        "SELECT to_string(uuid) FROM system.table_catalog WHERE database_name = 'default' AND object_name = '{}'",
        name.replace('\'', "''")
    );
    let result = db.query(&query).expect("table UUID");
    assert_eq!(result.rows.len(), 1, "{query}: {:?}", result.rows);
    let uuid =
        std::str::from_utf8(result.rows[0][0].as_bytes().expect("UUID text")).expect("UUID UTF-8");
    directory.join(coordinator_types::table_data_path(
        coordinator_types::parse_uuid(uuid).expect("valid table UUID"),
    ))
}
