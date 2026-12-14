/*!
 * Replication helpers for `MergeColumns`: part file enumeration, merge-coalescing lookup,
 * online snapshot export, and atomic idempotent publication of replicated parts.
 */

use coordinator_files::FileStore;
use coordinator_replication::PartRef;
use coordinator_types::{Error, ErrorCode, Result};

use crate::part::{PartName, part_dir, table_dir};
use crate::parts::{PartSets, next_tmp};

/** Convert an internal [`PartName`] into a transportable [`PartRef`]. */
pub(crate) fn part_ref(name: &PartName) -> PartRef {
    PartRef {
        partition_id: name.partition.as_str().to_owned(),
        name: name.to_string(),
        min_block: name.min_block,
        max_block: name.max_block,
        level: u64::from(name.level),
        mutation: name.mutation,
    }
}

/**
 * Recursively list every file inside `part_name` of `table_id` as `(relative_path, byte_len)`,
 * sorted lexicographically so checksums and streaming order are deterministic.
 */
pub fn list_part_files(
    files: &dyn FileStore,
    table_id: u128,
    part_name: &str,
) -> Result<Vec<(String, u64)>> {
    let base = part_dir(table_id, part_name);
    if !files.exists(&base)? {
        return Err(Error::new(
            ErrorCode::IoError,
            format!("replicated part directory '{base}' no longer exists"),
        ));
    }
    let mut out = Vec::new();
    collect_files_recursive(files, &base, "", &mut out)?;
    out.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(out)
}

fn collect_files_recursive(
    files: &dyn FileStore,
    dir: &str,
    prefix: &str,
    out: &mut Vec<(String, u64)>,
) -> Result<()> {
    let mut names = files.list(dir)?;
    names.sort();
    for entry in names {
        let full = format!("{dir}/{entry}");
        let rel = if prefix.is_empty() {
            entry
        } else {
            format!("{prefix}/{entry}")
        };
        if files.is_dir(&full)? {
            collect_files_recursive(files, &full, &rel, out)?;
        } else {
            let len = files.open_read(&full)?.len()?;
            out.push((rel, len));
        }
    }
    Ok(())
}

/** Full virtual path to one file inside `part_name` of `table_id`. */
pub fn part_file_path(table_id: u128, part_name: &str, rel_path: &str) -> String {
    format!("{}/{rel_path}", part_dir(table_id, part_name))
}

/**
 * Locate the current active part in `partition_id` covering `[min_block, max_block]` for
 * merge coalescing. Returns `None` if the table is gone or has no covering active part.
 */
pub fn find_covering_part(
    files: &dyn FileStore,
    table_id: u128,
    partition_id: &str,
    min_block: u64,
    max_block: u64,
) -> Result<Option<PartRef>> {
    let set = files.caches().get::<PartSets>().get(table_id);
    if set.is_gone() || !files.exists(&table_dir(table_id))? {
        return Ok(None);
    }
    let active = set.active(files)?;
    let covering = active
        .iter()
        .filter(|p| {
            p.name.partition.as_str() == partition_id
                && p.name.min_block <= min_block
                && p.name.max_block >= max_block
        })
        .max_by_key(|p| (p.name.level, p.name.mutation))
        .map(|p| part_ref(&p.name));
    Ok(covering)
}

/** Snapshot all currently active parts of `table_id` (used for Online Bootstrap). */
pub fn active_parts_snapshot(files: &dyn FileStore, table_id: u128) -> Result<Vec<PartRef>> {
    let set = files.caches().get::<PartSets>().get(table_id);
    if set.is_gone() || !files.exists(&table_dir(table_id))? {
        return Ok(Vec::new());
    }
    let active = set.active(files)?;
    Ok(active.iter().map(|p| part_ref(&p.name)).collect())
}

/**
 * Create a clean staging directory (`tmp_repl_<part_name>_<serial>`) inside `table_id`'s
 * virtual store directory, returning `(tmp_dir_name, full_virtual_path)`.
 */
pub fn stage_replicated_part_dir(
    files: &dyn FileStore,
    table_id: u128,
    part_name: &str,
) -> Result<(String, String)> {
    // Load the PartSet first so `load()` sweeps any stale `tmp_*` dirs from prior crashes
    // BEFORE we create this staging directory (otherwise `ensure_loaded` during publish
    // would delete the freshly staged `tmp_repl_*` directory).
    files
        .caches()
        .get::<PartSets>()
        .get(table_id)
        .ensure_loaded_for_replication(files)?;
    let tmp_name = format!("tmp_repl_{part_name}_{}", next_tmp());
    let full = part_dir(table_id, &tmp_name);
    files.create_dir(&table_dir(table_id))?;
    files.create_dir(&full)?;
    Ok((tmp_name, full))
}

/**
 * Validate and atomically publish a staged replicated part into `table_id`'s live [`PartSet`].
 *
 * Idempotent: returns `Ok(false)` if an equal or strictly covering part is already active.
 */
pub fn publish_replicated_part(
    files: &dyn FileStore,
    table_id: u128,
    tmp_dir_name: &str,
    part_name: &str,
    sync: bool,
) -> Result<bool> {
    let parsed = PartName::from_dir(part_name).ok_or_else(|| {
        Error::new(
            ErrorCode::FormatError,
            format!("invalid replicated part name '{part_name}'"),
        )
    })?;
    let set = files.caches().get::<PartSets>().get(table_id);
    set.publish_replicated_part(files, tmp_dir_name, parsed, sync)
}

/** Remove all currently active parts of `table_id` on a replica. */
pub fn truncate_replicated_table(files: &dyn FileStore, table_id: u128) -> Result<()> {
    let set = files.caches().get::<PartSets>().get(table_id);
    set.truncate_replicated(files)
}

/** Remove all currently active parts of `partition_id` of `table_id` on a replica. */
pub fn drop_replicated_partition(
    files: &dyn FileStore,
    table_id: u128,
    partition_id: &str,
) -> Result<()> {
    let set = files.caches().get::<PartSets>().get(table_id);
    set.drop_partition_replicated(files, partition_id)
}
