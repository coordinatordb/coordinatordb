/*! Metadata filename encoding, directory path conventions, atomic file I/O, and SQL metadata helpers. */

use crate::TableDef;
use coordinator_files::FileStore;
use coordinator_sql::{
    CreateMaterializedView, CreateTable, CreateTableBody, Layout, TableConstraintKind,
    format_create_materialized_view,
};
use coordinator_types::{Error, Result, new_uuid, parse_uuid};

/** Seconds a dropped on-disk table or database waits before its files are removed. */
pub(crate) const DROP_DELAY: u64 = 480;

/** Encode a SQL name as one reversible filesystem component. */
pub fn encode_filename(name: &str) -> String {
    let mut out = String::new();
    for byte in name.bytes() {
        if byte.is_ascii_alphanumeric() || byte == b'_' {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

pub(super) fn decode_filename(name: &str) -> Result<String> {
    let mut out = Vec::new();
    let bytes = name.as_bytes();
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at] == b'%' {
            let text = name
                .get(at + 1..at + 3)
                .ok_or_else(|| Error::format("Invalid metadata filename"))?;
            out.push(
                u8::from_str_radix(text, 16)
                    .map_err(|_| Error::format("Invalid metadata filename"))?,
            );
            at += 3;
        } else {
            out.push(bytes[at]);
            at += 1;
        }
    }
    String::from_utf8(out).map_err(|_| Error::format("Invalid metadata filename"))
}

pub(crate) fn db_path(name: &str) -> String {
    format!("metadata/{}.sql", encode_filename(name))
}

pub(crate) fn db_dir(name: &str) -> String {
    format!("metadata/{}", encode_filename(name))
}

pub(crate) fn object_path(database: &str, name: &str) -> String {
    format!("{}/{}.sql", db_dir(database), encode_filename(name))
}

pub(crate) fn dictionary_path(database: &str, name: &str) -> String {
    format!(
        "{}/dictionaries/{}.sql",
        db_dir(database),
        encode_filename(name)
    )
}

pub(crate) fn sequence_path(database: &str, name: &str) -> String {
    format!(
        "{}/sequences/{}.sql",
        db_dir(database),
        encode_filename(name)
    )
}

pub(crate) fn trigger_path(database: &str, name: &str) -> String {
    format!(
        "{}/triggers/{}.sql",
        db_dir(database),
        encode_filename(name)
    )
}

pub(crate) fn procedure_path(database: &str, name: &str) -> String {
    format!(
        "{}/procedures/{}.sql",
        db_dir(database),
        encode_filename(name)
    )
}

pub(crate) fn function_path(name: &str) -> String {
    format!("user_defined/{}.sql", encode_filename(name))
}

pub(crate) fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |time| time.as_secs())
}

pub(crate) fn read_text(files: &dyn FileStore, path: &str) -> Result<String> {
    let file = files.open(path)?;
    let len =
        usize::try_from(file.len()?).map_err(|_| Error::format("Metadata file is too large"))?;
    let mut bytes = vec![0; len];
    file.read_exact_at(&mut bytes, 0)?;
    String::from_utf8(bytes)
        .map_err(|_| Error::format(format!("Metadata file {path} is not UTF-8")))
}

pub(super) fn revision(sql: &str) -> Result<u128> {
    sql.lines()
        .rev()
        .find_map(|line| line.strip_prefix("-- revision: "))
        .map(parse_uuid)
        .transpose()?
        .ok_or_else(|| Error::format("Metadata has no revision"))
}

/** Atomically publish one durable file. An error value means its rename already committed. */
pub(crate) fn write_atomic(files: &dyn FileStore, path: &str, text: &str) -> Result<Option<Error>> {
    let parent = path.rsplit_once('/').map_or("", |(parent, _)| parent);
    files.create_dir(parent)?;
    let temporary = format!("{path}.tmp");
    let published = (|| -> Result<()> {
        let file = files.create(&temporary)?;
        file.write_all_at(text.as_bytes(), 0)?;
        file.sync()?;
        drop(file);
        files.rename(&temporary, path)
    })();
    if let Err(err) = published {
        let _ = files.remove_file(&temporary);
        return Err(err);
    }
    Ok(files.sync_dir(parent).err())
}

/** Canonical index references survive moving or renaming the owning table. */
pub(crate) fn record_index_expressions(create: &mut CreateTable, def: &TableDef) {
    if let CreateTableBody::Columns { constraints, .. } = &mut create.body {
        let declarations = constraints.iter_mut().filter_map(|c| match &mut c.kind {
            TableConstraintKind::Index(index) => Some(index),
            _ => None,
        });
        for (declaration, index) in declarations.zip(def.skipping_indexes()) {
            declaration.expr = index.expr.clone();
        }
    }
}

/** Restored definitions must never adopt unrelated summaries through a missing or shared UUID. */
pub(super) fn validate_part_generations(create: &CreateTable) -> Result<()> {
    if let CreateTableBody::Columns { constraints, .. } = &create.body {
        let mut generations = std::collections::HashSet::new();
        for constraint in constraints {
            let (id, name) = match &constraint.kind {
                TableConstraintKind::Index(index) => (index.id, &index.name),
                TableConstraintKind::Projection(projection) => (projection.id, &projection.name),
                _ => continue,
            };
            if !id.is_some_and(|id| id != 0 && generations.insert(id)) {
                return Err(Error::format(format!(
                    "Missing or duplicate UUID for {name}"
                )));
            }
        }
    }
    Ok(())
}

/** User DDL always creates a fresh generation, even when replaying exported metadata. */
pub(crate) fn initialize_part_generations(create: &mut CreateTable) -> Result<()> {
    if let CreateTableBody::Columns { constraints, .. } = &mut create.body {
        for constraint in constraints {
            match &mut constraint.kind {
                TableConstraintKind::Index(index) => index.id = Some(new_uuid()?),
                TableConstraintKind::Projection(projection) => projection.id = Some(new_uuid()?),
                _ => {}
            }
        }
    }
    Ok(())
}

/** Format a materialized view metadata file with an optional `-- definer:` header comment. */
pub(crate) fn format_mv_metadata_file(metadata: &CreateMaterializedView, definer: &str) -> String {
    let body = format_create_materialized_view(metadata, None, Layout::MultiLine);
    if definer.is_empty() {
        body
    } else {
        format!("-- definer: {definer}\n{body}")
    }
}

/** Extract the `-- definer: <name>` header comment from persisted MV metadata, if present. */
pub(super) fn extract_definer_comment(sql: &str) -> String {
    sql.lines()
        .find_map(|line| line.strip_prefix("-- definer: "))
        .map(str::trim)
        .unwrap_or("")
        .to_string()
}
