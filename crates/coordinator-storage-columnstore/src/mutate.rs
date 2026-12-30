/*!
 * What a mutation does to one part: a new version of the part, `all_a_b_l_N` (the mutation's
 * number), with hard links to every file that stays as it was.
 * Each kind of change touches as little as it can:
 *
 * * a change of columns writes a new `meta`, links the files of a renamed column under the new
 *   name, leaves out those of a dropped one, and converts only a column whose type changed;
 * * `DELETE FROM` writes a new mask;
 * * `UPDATE` writes a sparse patch of only the rows and columns it changes;
 * * `ALTER TABLE ... UPDATE` writes the columns it changes, every row of them;
 * * `ALTER TABLE ... DELETE` writes the part anew without the rows ([`rewrite_part`]);
 * * a part in which no row matches is cloned: it gets the version all the same, so the mutation
 *   counts as done for it, and no column is rewritten.
 *
 * Stable primary-key bounds select candidate parts and granules through the same sparse index
 * as a query. Lightweight deletes and updates evaluate their rows once. Other mutations first
 * find a match there, then rewrite what their commands change; unchanged parts take hard links.
 */

use std::sync::Arc;

use coordinator_columns::ColumnBuffer;
use coordinator_files::FileStore;
use coordinator_storage::{Cancel, ColumnCommand, DataCommand, DataProgram, MutationBody};
use coordinator_types::{CastMode, Caster, DataType, Error, Result, Row, Value};
use roaring::RoaringTreemap;

use crate::cache::PartSource;
use crate::columns::{ColumnView, Fills, PartColumns, PendingCommand, data_version, locate};
use crate::mask::{GranuleSkips, write_mask};
use crate::merge::rewrite_part;
use crate::observer::{Observer, Point, Work};
use crate::part::meta::{ColumnMeta, IndexMeta, PartMeta};
use crate::part::reader::{PartReader, ReadAhead};
use crate::part::skipping::{self, IndexWriter};
use crate::part::writer::{ColumnsWriter, WrittenColumns};
use crate::part::{
    MASK_FILE, PATCH_FILE, PRIMARY_FILE, PartName, dict_file, marks_file, part_dir, stream_file,
};
use crate::parts::{NewPart, PartEntry, unix_seconds};
use crate::patch::{Patch, write_patch};
use crate::scan::{OwnedRange, granules_of, may_hold};
use crate::write::{TableWriter, notify};

/** The name of the directory a mutation holds a part in, on the way to writing it anew. */
fn stage_dir(tmp_dir: &str) -> String {
    format!("{tmp_dir}_stage")
}

/**
 * Write the new version of `part` that mutation `version`, doing `body`, makes, under the name
 * `tmp_dir`. `pending` are the changes of columns not yet applied to every part.
 *
 * # Returns
 *
 * The part ready to take its place, or `None` when `cancel` stopped the work; the temporary
 * directories then stay for the caller to remove ([`remove_tmp`]).
 *
 * # Errors
 *
 * The errors of reading the part, of evaluating the mutation, of converting a column, and of
 * writing; the temporary directories stay as above.
 */
#[allow(clippy::too_many_arguments)]
pub fn mutate_part(
    w: &TableWriter<'_>,
    source: &PartSource<'_>,
    part: &PartEntry,
    version: u64,
    body: &MutationBody,
    pending: &[PendingCommand],
    tmp_dir: &str,
    cancel: Option<&Cancel>,
) -> Result<Option<NewPart>> {
    let name = PartName {
        mutation: version,
        ..part.name
    };
    let entry = match body {
        MutationBody::Columns(commands) => {
            mutate_columns(w, source, part, commands, pending, tmp_dir, name, cancel)?
        }
        MutationBody::Data(program) => mutate_rows(
            w, source, part, program, version, pending, tmp_dir, name, cancel,
        )?,
        MutationBody::Index { id, materialize } => mutate_indexes(
            w,
            source,
            part,
            pending,
            *id,
            *materialize,
            tmp_dir,
            name,
            cancel,
        )?,
        MutationBody::Ttl(_) => materialize_ttl(w, source, part, pending, tmp_dir, name, cancel)?,
    };
    Ok(entry.map(|entry| NewPart {
        tmp_dir: tmp_dir.to_string(),
        entry,
    }))
}

/** Apply the current lifecycle definition to one existing part. */
fn materialize_ttl(
    w: &TableWriter<'_>,
    source: &PartSource<'_>,
    part: &PartEntry,
    pending: &[PendingCommand],
    tmp_dir: &str,
    name: PartName,
    cancel: Option<&Cancel>,
) -> Result<Option<PartEntry>> {
    let reader = source
        .open(part.name, w.table, w.key)?
        .with_read_ahead(ReadAhead::Selected);
    let mask = source.mask(part)?;
    let Some(finished) = rewrite_part(
        w,
        source.files(),
        pending,
        reader,
        name,
        mask,
        tmp_dir,
        cancel,
    )?
    else {
        return Ok(None);
    };
    finished.sync_merged()?;
    Ok(Some(finished.part.entry(name)))
}

/**
 * Remove the temporary directories a [`mutate_part`] left under the name `tmp_dir`. One that
 * cannot be removed goes at the table's next load.
 */
pub fn remove_tmp(files: &dyn FileStore, table_id: u128, tmp_dir: &str) {
    let _ = files.remove_dir(&part_dir(table_id, tmp_dir));
    let stage = part_dir(table_id, &stage_dir(tmp_dir));
    if files.exists(&stage).unwrap_or(false) {
        let _ = files.remove_dir(&stage);
    }
}

/**
 * Link the files of column `column` of the part in `from` into `to`, under the name `name`.
 *
 * # Errors
 *
 * `IO_ERROR` from the file store.
 */
fn link_column(
    files: &dyn FileStore,
    from: &str,
    to: &str,
    column: &ColumnMeta,
    name: &str,
) -> Result<()> {
    if column.expired {
        return Ok(());
    }
    for stream in &column.streams {
        files.hard_link(
            &format!("{from}/{}", stream_file(&column.name, &stream.path)),
            &format!("{to}/{}", stream_file(name, &stream.path)),
        )?;
        if stream.dict_bytes > 0 {
            files.hard_link(
                &format!("{from}/{}", dict_file(&column.name, &stream.path)),
                &format!("{to}/{}", dict_file(name, &stream.path)),
            )?;
        }
    }
    files.hard_link(
        &format!("{from}/{}", marks_file(&column.name)),
        &format!("{to}/{}", marks_file(name)),
    )
}

/**
 * Write a part's `meta` in `dir` with its total length worked out, durable when `sync` is set.
 *
 * # Returns
 *
 * The record and its file's length.
 *
 * # Errors
 *
 * `IO_ERROR` from the file store.
 */
fn write_meta(
    files: &dyn FileStore,
    dir: &str,
    mut meta: PartMeta,
    mask_len: u64,
    sync: bool,
) -> Result<(PartMeta, u64)> {
    meta.modified = unix_seconds();
    write_meta_with_timestamp(files, dir, meta, mask_len, sync)
}

fn write_meta_with_timestamp(
    files: &dyn FileStore,
    dir: &str,
    mut meta: PartMeta,
    mask_len: u64,
    sync: bool,
) -> Result<(PartMeta, u64)> {
    let columns: u64 = meta
        .columns
        .iter()
        .map(|c| {
            c.marks_bytes
                + c.streams
                    .iter()
                    .map(|s| s.bytes + s.dict_bytes)
                    .sum::<u64>()
        })
        .sum();
    let indexes: u64 = meta
        .indexes
        .iter()
        .map(|index| index.bytes + index.marks_bytes)
        .sum();
    meta.bytes = meta.primary_bytes + columns + mask_len + meta.patch_bytes + indexes;
    let len = meta.write(files, dir, sync)?;
    if sync {
        files.sync_dir(dir)?;
    }
    Ok((meta, len))
}

/** The length of the mask file in part directory `dir` of a part with `deleted` removed rows. */
fn mask_len(files: &dyn FileStore, dir: &str, deleted: u64) -> Result<u64> {
    if deleted == 0 {
        return Ok(0);
    }
    files.open(&format!("{dir}/{MASK_FILE}"))?.len()
}

/** Hard-link a part's existing patch into its new version. */
fn link_patch(files: &dyn FileStore, old_dir: &str, dir: &str, patch_bytes: u64) -> Result<()> {
    if patch_bytes > 0 {
        files.hard_link(
            &format!("{old_dir}/{PATCH_FILE}"),
            &format!("{dir}/{PATCH_FILE}"),
        )?;
    }
    Ok(())
}

/** Write a nonempty patch into a new part and return its recorded length. */
fn store_patch(files: &dyn FileStore, dir: &str, patch: &Patch, sync: bool) -> Result<u64> {
    if patch.is_empty() {
        return Ok(0);
    }
    write_patch(files, &format!("{dir}/{PATCH_FILE}"), patch, sync)
}

/** Materialize the requested indexes or projections over current logical values. */
#[allow(clippy::too_many_arguments)]
fn build_indexes(
    w: &TableWriter<'_>,
    reader: &PartReader<'_>,
    name: PartName,
    pending: &[PendingCommand],
    dir: &str,
    mask: Option<&RoaringTreemap>,
    ids: &[u128],
    part_order: bool,
    cancel: Option<&Cancel>,
) -> Result<Option<Vec<IndexMeta>>> {
    if ids.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let (files, _) = reader.location();
    let programs = w.indexes.get(files, w.table)?;
    let view = ColumnView {
        def: w.table,
        fills: w.fills,
        pending,
        upto: u64::MAX,
    };
    let mut writers = Vec::new();
    for program in programs.iter().filter(|p| ids.contains(&p.index.id)) {
        let reads = program.expression.reads();
        let uses_defaults = reads.iter().any(|&p| {
            locate(
                reader.meta(),
                &w.table.columns[p].name,
                pending,
                data_version(name),
                view.upto,
                p,
            )
            .is_none()
        });
        if uses_defaults {
            let sources = PartColumns::open(files, reader, &view, name, reads)?;
            // A volatile DEFAULT on an old part computes a fresh value on each read.
            // No persisted summary of its current value can exclude a subsequent value.
            if sources
                .computed
                .iter()
                .any(|(_, expr)| !expr.is_deterministic())
            {
                continue;
            }
        }
        let mut writer = IndexWriter::create(files, dir, program.clone())?;
        if uses_defaults {
            writer.uses_defaults(w.table.storage.metadata_revision);
        }
        writers.push(writer);
    }
    let mut projections = Vec::new();
    for def in w.table.projections().iter().filter(|p| ids.contains(&p.id)) {
        // A missing physical input may be supplied by a volatile column default.
        if crate::part::projection::inputs(def).all(|p| {
            locate(
                reader.meta(),
                &w.table.columns[p].name,
                pending,
                data_version(name),
                view.upto,
                p,
            )
            .is_some()
        }) {
            projections.push(crate::part::projection::RealizedProjection::new(
                files, dir, w.table, def, part_order,
            )?);
        }
    }
    if writers.is_empty() && projections.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let mut want: Vec<_> = writers
        .iter()
        .flat_map(|writer| writer.program.expression.reads().iter().copied())
        .collect();
    want.extend(
        projections
            .iter()
            .flat_map(|p| crate::part::projection::inputs(&p.writer.def)),
    );
    want.sort_unstable();
    want.dedup();
    let columns = PartColumns::open(files, reader, &view, name, &want)?;
    let mut rows = RowReader {
        values: vec![Vec::new(); columns.stored.len()],
        columns,
        width: w.table.columns.len(),
        observer: w.observer,
        table: &w.table.name,
    };
    let mut skips = GranuleSkips::default();
    let mut row = vec![Value::Null; rows.width];
    for granule in 0..reader.meta().granules {
        if cancel.is_some_and(Cancel::is_cancelled) {
            return Ok(None);
        }
        let count = reader.granule_rows(granule);
        let first = reader.meta().layout().first(granule);
        skips.load(mask, first, count);
        let mut at = skips.next_kept(0);
        if at < count {
            rows.load(granule)?;
        }
        while at < count {
            rows.take_into(at, &mut row)?;
            let physical_row = first + at as u64;
            for writer in &mut writers {
                writer.push(&row, physical_row)?;
            }
            for writer in &mut projections {
                writer.push(&row, physical_row)?;
            }
            at = skips.next_kept(at + 1);
        }
        for writer in &mut writers {
            writer.end_granule()?;
        }
        for writer in &mut projections {
            writer.end_granule()?;
        }
    }
    let mut metadata = Vec::with_capacity(writers.len());
    for writer in writers {
        let (meta, handles) = writer.finish()?;
        if w.settings.sync_on_insert {
            for handle in handles {
                handle.sync()?;
            }
        }
        metadata.push(meta);
    }
    for projection in projections {
        let Some((meta, handles)) = projection.finish(cancel)? else {
            return Ok(None);
        };
        if w.settings.sync_on_insert {
            for handle in handles {
                handle.sync()?;
            }
        }
        metadata.push(meta);
    }
    Ok(Some(metadata))
}

/** A clear or rebuild publishes a new immutable part version while snapshots retain the old one. */
#[allow(clippy::too_many_arguments)]
fn mutate_indexes(
    w: &TableWriter<'_>,
    source: &PartSource<'_>,
    part: &PartEntry,
    pending: &[PendingCommand],
    id: u128,
    materialize: bool,
    tmp_dir: &str,
    name: PartName,
    cancel: Option<&Cancel>,
) -> Result<Option<PartEntry>> {
    let files = source.files();
    let dir = part_dir(w.table.storage.table_id, tmp_dir);
    let reader = source
        .open(part.name, w.table, w.key)?
        .with_read_ahead(ReadAhead::Selected);
    let mut meta = reader.meta().clone();
    meta.indexes.retain(|index| index.id != id);
    let mask_len = link_part_files(w, source, part, tmp_dir, &meta)?;
    if materialize {
        let mask = source.mask(part)?;
        let Some(built) = build_indexes(
            w,
            &reader,
            part.name,
            pending,
            &dir,
            mask.as_deref(),
            &[id],
            true,
            cancel,
        )?
        else {
            return Ok(None);
        };
        meta.indexes.extend(built);
    }
    let (meta, len) = write_meta(files, &dir, meta, mask_len, w.settings.sync_on_insert)?;
    notify(w, Point::PartWritten(Work::Mutation));
    Ok(Some(PartEntry::of_meta(name, meta, len)))
}

/** Mark only index blocks overlapping changed physical granules. Unknown generations are retired
 * conservatively because a concurrent definition change may have different dependencies. */
fn invalidate_indexes(
    meta: &mut PartMeta,
    def: &coordinator_catalog::TableDef,
    changed: &[usize],
    touched: &[u64],
) {
    meta.indexes.retain_mut(|record| {
        if touched.is_empty() {
            return true;
        }
        if let Some(projection) = def.projections().iter().find(|p| p.id == record.id) {
            return !crate::part::projection::inputs(projection).any(|p| changed.contains(&p));
        }
        let Some(index) = def
            .skipping_indexes()
            .iter()
            .find(|index| index.id == record.id)
        else {
            return false;
        };
        if record.default_revision.is_some()
            || index
                .dependencies
                .iter()
                .any(|input| changed.contains(input))
        {
            record
                .invalid
                .extend(touched.iter().map(|g| g / index.granularity as u64));
            record.invalid.sort_unstable();
            record.invalid.dedup();
        }
        true
    });
}

/**
 * A column of the part as a change of columns leaves it: its files stay under the name it had, and
 * it may take a new name or a new type.
 */
struct Planned<'m> {
    old: &'m ColumnMeta,
    name: String,
    ty: DataType,
}

/**
 * The new version of `part` for a change of columns: see the [module documentation](self).
 *
 * # Errors
 *
 * See [`mutate_part`]; `CANNOT_PARSE_TEXT` and the like from a value that does not convert.
 */
#[allow(clippy::too_many_arguments)]
fn mutate_columns(
    w: &TableWriter<'_>,
    source: &PartSource<'_>,
    part: &PartEntry,
    commands: &[ColumnCommand],
    pending: &[PendingCommand],
    tmp_dir: &str,
    name: PartName,
    cancel: Option<&Cancel>,
) -> Result<Option<PartEntry>> {
    let files = source.files();
    let id = w.table.storage.table_id;
    let meta = source.meta(part.name)?;
    let mut planned: Vec<Planned<'_>> = meta
        .columns
        .iter()
        .map(|old| Planned {
            old,
            name: old.name.clone(),
            ty: old.ty.clone(),
        })
        .collect();
    for command in commands {
        match command {
            ColumnCommand::DropIndex(_) | ColumnCommand::BuildIndex(_) => {}
            ColumnCommand::Drop(column) => planned.retain(|c| c.name != *column),
            ColumnCommand::Rename { from, to } => {
                if from != to && planned.iter().any(|c| c.name == *from) {
                    planned.retain(|c| c.name != *to);
                    if let Some(column) = planned.iter_mut().find(|c| c.name == *from) {
                        column.name = to.clone();
                    }
                }
            }
            ColumnCommand::Modify { name, ty } => {
                if let Some(column) = planned.iter_mut().find(|c| c.name == *name) {
                    column.ty = ty.clone();
                }
            }
        }
    }
    let (old_dir, dir) = (part_dir(id, &part.name.to_string()), part_dir(id, tmp_dir));
    files.place_on_disk(&files.disk_of(&part_dir(id, &part.name.to_string()))?, &dir)?;
    files.create_dir(&dir)?;
    let rewrites: Vec<&Planned<'_>> = planned
        .iter()
        .filter(|c| !c.old.expired && c.ty != c.old.ty)
        .collect();
    let (mut written, open) = if rewrites.is_empty() || meta.granules == 0 {
        (Vec::new(), Vec::new())
    } else {
        let reader = source
            .open(part.name, w.table, w.key)?
            .with_read_ahead(ReadAhead::Selected);
        match convert_columns(w, files, &reader, &dir, &rewrites, cancel)? {
            Some(WrittenColumns { metas, open, .. }) => (metas, open),
            None => return Ok(None),
        }
    };
    if w.settings.sync_on_insert {
        for file in &open {
            file.sync()?;
        }
    }
    let mut columns = Vec::with_capacity(planned.len());
    for column in &planned {
        if column.old.expired {
            // An expired column has no stored values; reads synthesize the target type's default.
            columns.push(ColumnMeta {
                name: column.name.clone(),
                ty: column.ty.clone(),
                expired: true,
                marks_bytes: 0,
                streams: Vec::new(),
                string_marks: Vec::new(),
                bounds: None,
                bound_rows: None,
                string_cycle: Vec::new(),
            });
            continue;
        }
        if column.ty != column.old.ty {
            if meta.granules > 0 {
                columns.push(written.remove(0));
                continue;
            }
            // A part of no rows has no granules to convert: only its record changes.
            columns.push(empty_column(w, files, &dir, column)?);
            continue;
        }
        link_column(files, &old_dir, &dir, column.old, &column.name)?;
        columns.push(ColumnMeta {
            name: column.name.clone(),
            ..column.old.clone()
        });
    }
    files.hard_link(
        &format!("{old_dir}/{PRIMARY_FILE}"),
        &format!("{dir}/{PRIMARY_FILE}"),
    )?;
    let mask = mask_len(files, &old_dir, meta.deleted)?;
    if mask > 0 {
        files.hard_link(
            &format!("{old_dir}/{MASK_FILE}"),
            &format!("{dir}/{MASK_FILE}"),
        )?;
    }
    // Derive the successor patch directly from `planned` so dropped, rewritten, or renamed
    // columns stay strictly consistent with the part's stored column metadata.
    let mut patch = Patch::default();
    if meta.patch_bytes > 0 {
        let old_patch = source.open(part.name, w.table, w.key)?.patch()?;
        for column in &planned {
            if column.old.expired || column.ty != column.old.ty {
                continue;
            }
            if let Some(patched) = old_patch.column(&column.old.name) {
                let mut patched = patched.as_ref().clone();
                patched.name = column.name.clone();
                patch.columns.push(Arc::new(patched));
            }
        }
        patch.normalize();
    }
    let patch_bytes = store_patch(files, &dir, &patch, w.settings.sync_on_insert)?;
    let mut meta = PartMeta {
        columns,
        patch_bytes,
        ..PartMeta::clone(&meta)
    };
    meta.indexes.retain(|index| {
        !commands
            .iter()
            .any(|cmd| matches!(cmd, ColumnCommand::DropIndex(id) if *id == index.id))
    });
    skipping::link(files, &old_dir, &dir, &meta.indexes)?;
    let rebuild: Vec<_> = commands
        .iter()
        .filter_map(|command| match command {
            ColumnCommand::BuildIndex(id) if !meta.indexes.iter().any(|built| built.id == *id) => {
                Some(*id)
            }
            _ => None,
        })
        .collect();
    if !rebuild.is_empty() {
        let reader = PartReader::staged(files, &dir, meta.clone());
        let deleted = source.mask(part)?;
        let Some(built) = build_indexes(
            w,
            &reader,
            name,
            pending,
            &dir,
            deleted.as_deref(),
            &rebuild,
            false,
            cancel,
        )?
        else {
            return Ok(None);
        };
        meta.indexes.extend(built);
    }
    let (meta, len) = write_meta(files, &dir, meta, mask, w.settings.sync_on_insert)?;
    notify(w, Point::PartWritten(Work::Mutation));
    Ok(Some(PartEntry::of_meta(name, meta, len)))
}

/** The record of a column of a part of no rows, with its empty files. */
fn empty_column(
    w: &TableWriter<'_>,
    files: &dyn FileStore,
    dir: &str,
    column: &Planned<'_>,
) -> Result<ColumnMeta> {
    let writer = ColumnsWriter::create(
        files,
        dir,
        &[(column.name.clone(), column.ty.clone())],
        &w.settings,
    )?;
    let mut written = writer.finish()?;
    Ok(written.metas.remove(0))
}

/**
 * Write the columns `columns` of the part `reader` reads in `dir`, converted to their new types,
 * a granule at a time.
 *
 * # Returns
 *
 * What was written, or `None` when `cancel` stopped it.
 *
 * # Errors
 *
 * The errors of reading, converting, and writing.
 */
fn convert_columns(
    w: &TableWriter<'_>,
    files: &dyn FileStore,
    reader: &PartReader<'_>,
    dir: &str,
    columns: &[&Planned<'_>],
    cancel: Option<&Cancel>,
) -> Result<Option<WrittenColumns>> {
    let named: Vec<(String, DataType)> = columns
        .iter()
        .map(|c| (c.name.clone(), c.ty.clone()))
        .collect();
    let mut writer = ColumnsWriter::create(files, dir, &named, &w.settings)?;
    writer.set_column_codecs_by_name(w.table)?;
    let meta = reader.meta();
    let mut sources = Vec::with_capacity(columns.len());
    for column in columns {
        let index = meta
            .find_column(&column.old.name, 0)
            .ok_or_else(|| Error::internal(format!("part has no column {}", column.old.name)))?;
        sources.push((
            reader.column(index)?,
            Caster::new(&column.old.ty, &column.ty, CastMode::Cast)?,
        ));
    }
    let mut buffers: Vec<ColumnBuffer> =
        named.iter().map(|(_, ty)| ColumnBuffer::new(ty)).collect();
    let mut values = Vec::new();
    let mut order: Vec<u32> = Vec::new();
    for granule in 0..meta.granules {
        let rows = reader.granule_rows(granule);
        for ((column, cast), buffer) in sources.iter_mut().zip(&mut buffers) {
            buffer.clear();
            values.clear();
            column.read_granule(granule, &mut values)?;
            for value in values.drain(..) {
                buffer.push(cast.cast(value)?)?;
            }
        }
        order.clear();
        order.extend(0..rows as u32);
        writer.write_granule(&buffers, &order)?;
        if cancel.is_some_and(Cancel::is_cancelled) {
            return Ok(None);
        }
    }
    writer.finish().map(Some)
}

/** What a mutation of rows did to one row. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    /** Nothing. */
    Kept,
    /** Columns changed. */
    Changed,
    /** `DELETE FROM` removed it: a new mask. */
    Marked,
    /** `ALTER TABLE ... DELETE` removed it: the part is written anew. */
    Removed,
}

/**
 * Run the commands over `row`, the logical row of the program's definition. Each sees the row as
 * the one before left it; each assignment of an `UPDATE` sees the row as it was before that
 * `UPDATE`. Once a row is removed, no later command sees it.
 *
 * # Errors
 *
 * The errors of evaluating the expressions.
 */
fn run_commands(
    commands: &[DataCommand],
    def: &coordinator_catalog::TableDef,
    nested: &[coordinator_catalog::NestedGroup<'_>],
    row: &mut Row,
    assigned: &mut Vec<(usize, Value)>,
) -> Result<Fate> {
    let mut fate = Fate::Kept;
    for command in commands {
        match command {
            DataCommand::Delete {
                predicate,
                lightweight,
            } => {
                if predicate.holds(row)? {
                    return Ok(if *lightweight {
                        Fate::Marked
                    } else {
                        Fate::Removed
                    });
                }
            }
            DataCommand::Update {
                predicate,
                assignments,
                derived,
                ..
            } => {
                if predicate.holds(row)? {
                    assigned.clear();
                    for (position, expr) in assignments {
                        assigned.push((*position, expr.eval(row)?));
                    }
                    for (position, value) in assigned.drain(..) {
                        row[position] = value;
                    }
                    for (position, expr) in derived {
                        row[*position] = expr.eval(row)?;
                    }
                    for group in nested {
                        group.check_row(&def.columns, row)?;
                    }
                    fate = Fate::Changed;
                }
            }
            DataCommand::Nothing => {}
        }
    }
    Ok(fate)
}

/** The part's rows as a mutation of rows reads them, a granule at a time. */
struct RowReader<'a> {
    columns: PartColumns<'a>,
    values: Vec<Vec<Value>>,
    width: usize,
    observer: Option<&'a dyn Observer>,
    table: &'a str,
}

impl RowReader<'_> {
    /** Load granule `granule`; its rows are then taken with [`take`](RowReader::take). */
    fn load(&mut self, granule: u64) -> Result<()> {
        for (column, values) in self.columns.stored.iter_mut().zip(&mut self.values) {
            values.clear();
            column.reader.read_granule(granule, values)?;
            if let Some(cast) = &column.cast {
                for value in values.iter_mut() {
                    *value = cast.cast(std::mem::replace(value, Value::Null))?;
                }
            }
        }
        if let Some(observer) = self.observer {
            observer.mutation_granule_read(self.table, granule);
        }
        Ok(())
    }

    /** Row `at` of the loaded granule, its other columns NULL. */
    fn take(&mut self, at: usize) -> Result<Row> {
        let mut row = vec![Value::Null; self.width];
        self.take_into(at, &mut row)?;
        Ok(row)
    }

    /** Reuse a logical row buffer when evaluating every live row of a materialization. */
    fn take_into(&mut self, at: usize, row: &mut [Value]) -> Result<()> {
        for (values, column) in self.values.iter_mut().zip(&self.columns.stored) {
            row[column.position] = std::mem::replace(&mut values[at], Value::Null);
        }
        self.columns.fill_row(row)
    }
}

/**
 * The union of the immutable primary-key ranges every command may reach. One unbounded
 * command makes it unbounded. A command can change a column another later predicate reads,
 * so only sorting-key bounds are used, and every candidate still runs all the commands.
 */
fn key_ranges(program: &DataProgram, key: &crate::key::Key) -> Option<Vec<OwnedRange>> {
    let mut ranges = Vec::new();
    for command in &program.commands {
        let predicate = match command {
            DataCommand::Delete { predicate, .. } => predicate,
            DataCommand::Update {
                predicate,
                assignments,
                derived,
                ..
            } => {
                // A generated column can depend on an assigned one. If a program ever
                // changes a key through that dependency, its later bounds are unsafe.
                if assignments.iter().chain(derived).any(|(position, _)| {
                    program
                        .def
                        .storage
                        .sorting_key
                        .as_ref()
                        .is_some_and(|sorting| sorting.columns.contains(position))
                }) {
                    return None;
                }
                predicate
            }
            DataCommand::Nothing => continue,
        };
        ranges.extend(
            predicate
                .key_ranges()?
                .iter()
                .map(|range| OwnedRange::of(range, key.primary_len)),
        );
    }
    Some(ranges)
}

/**
 * Write sparse values for a lightweight update. Only candidate granules are read, and only the
 * changed rows and columns enter the new patch; every base column file stays a hard link.
 */
#[allow(clippy::too_many_arguments)]
fn patch_rows(
    w: &TableWriter<'_>,
    source: &PartSource<'_>,
    part: &PartEntry,
    program: &DataProgram,
    version: u64,
    pending: &[PendingCommand],
    tmp_dir: &str,
    name: PartName,
    reader: PartReader<'_>,
    old_mask: Option<Arc<RoaringTreemap>>,
    selected: Vec<u64>,
    cancel: Option<&Cancel>,
) -> Result<Option<PartEntry>> {
    let files = source.files();
    let mut meta = reader.meta().clone();
    let fills = Fills::default();
    let view = ColumnView {
        def: &program.def,
        fills: &fills,
        pending,
        upto: version,
    };
    let touched = program.touched();
    let nested = program.def.nested_groups();
    let columns = PartColumns::open(files, &reader, &view, part.name, &touched)?;
    let values = vec![Vec::new(); columns.stored.len()];
    let mut rows = RowReader {
        columns,
        values,
        width: program.def.columns.len(),
        observer: w.observer,
        table: &w.table.name,
    };
    let mut changed: Vec<(usize, String, DataType)> = Vec::new();
    for command in &program.commands {
        if let DataCommand::Update {
            assignments,
            derived,
            ..
        } = command
        {
            for &(position, _) in assignments.iter().chain(derived) {
                let column = &program.def.columns[position];
                if column.is_virtual_generated()
                    || changed.iter().any(|(seen, _, _)| *seen == position)
                {
                    continue;
                }
                let index = locate(
                    &meta,
                    &column.name,
                    pending,
                    data_version(part.name),
                    version,
                    position,
                )
                .ok_or_else(|| Error::internal("a lightweight update writes a missing column"))?;
                changed.push((
                    position,
                    meta.columns[index].name.clone(),
                    meta.columns[index].ty.clone(),
                ));
            }
        }
    }

    let mut patch = reader.patch()?.as_ref().clone();
    let mut touched_granules = Vec::new();
    let mut any_changed = false;
    let mut assigned = Vec::new();
    let mut skips = GranuleSkips::default();
    for granule in selected {
        let count = reader.granule_rows(granule);
        let first = meta.layout().first(granule);
        rows.load(granule)?;
        skips.load(old_mask.as_deref(), first, count);
        let mut next_kept = skips.next_kept(0);
        while next_kept < count {
            let at = next_kept;
            let mut row = rows.take(at)?;
            if run_commands(
                &program.commands,
                &program.def,
                &nested,
                &mut row,
                &mut assigned,
            )? == Fate::Changed
            {
                any_changed = true;
                if !meta.indexes.is_empty() && touched_granules.last() != Some(&granule) {
                    touched_granules.push(granule);
                }
                let absolute = first + at as u64;
                for (position, column, ty) in &changed {
                    let values = &mut patch.column_mut(column, ty).rows;
                    let value = row[*position].clone();
                    match values.binary_search_by_key(&absolute, |(row, _)| *row) {
                        Ok(index) => values[index].1 = value,
                        Err(index) => values.insert(index, (absolute, value)),
                    }
                }
            }
            next_kept = skips.next_kept(at + 1);
        }
        if cancel.is_some_and(Cancel::is_cancelled) {
            return Ok(None);
        }
    }
    if !any_changed {
        return clone_part(w, source, part, name, tmp_dir).map(Some);
    }
    patch.normalize();

    let id = w.table.storage.table_id;
    let old_dir = part_dir(id, &part.name.to_string());
    let dir = part_dir(id, tmp_dir);
    files.place_on_disk(&files.disk_of(&part_dir(id, &part.name.to_string()))?, &dir)?;
    files.create_dir(&dir)?;
    for column in &meta.columns {
        link_column(files, &old_dir, &dir, column, &column.name)?;
    }
    files.hard_link(
        &format!("{old_dir}/{PRIMARY_FILE}"),
        &format!("{dir}/{PRIMARY_FILE}"),
    )?;
    let mask = mask_len(files, &old_dir, meta.deleted)?;
    if mask > 0 {
        files.hard_link(
            &format!("{old_dir}/{MASK_FILE}"),
            &format!("{dir}/{MASK_FILE}"),
        )?;
    }
    let sync = w.settings.sync_on_insert;
    let patch_bytes = store_patch(files, &dir, &patch, sync)?;
    let targets: Vec<_> = changed.iter().map(|(position, _, _)| *position).collect();
    invalidate_indexes(&mut meta, &program.def, &targets, &touched_granules);
    skipping::link(files, &old_dir, &dir, &meta.indexes)?;
    let (meta, len) = write_meta(
        files,
        &dir,
        PartMeta {
            patch_bytes,
            ..meta
        },
        mask,
        sync,
    )?;
    notify(w, Point::PartWritten(Work::Mutation));
    Ok(Some(PartEntry::of_meta(name, meta, len)))
}

/**
 * The new version of `part` for a mutation of rows: see the [module documentation](self).
 *
 * # Errors
 *
 * See [`mutate_part`].
 */
#[allow(clippy::too_many_arguments)]
fn mutate_rows(
    w: &TableWriter<'_>,
    source: &PartSource<'_>,
    part: &PartEntry,
    program: &DataProgram,
    version: u64,
    pending: &[PendingCommand],
    tmp_dir: &str,
    name: PartName,
    cancel: Option<&Cancel>,
) -> Result<Option<PartEntry>> {
    let files = source.files();
    let id = w.table.storage.table_id;
    let ranges = key_ranges(program, w.key);
    if ranges
        .as_ref()
        .is_some_and(|ranges| ranges.is_empty() || !may_hold(w.key, ranges, part))
    {
        return clone_part(w, source, part, name, tmp_dir).map(Some);
    }
    let reader = source
        .open(part.name, w.table, w.key)?
        .with_read_ahead(ReadAhead::Selected);
    let meta = source.meta(part.name)?;
    let old_mask = source.mask(part)?;
    let selected = granules_of(
        w.table,
        w.key,
        None,
        ranges.as_deref().unwrap_or_default(),
        &reader,
        part,
        old_mask.as_deref(),
    )?;
    if selected.is_empty() {
        return clone_part(w, source, part, name, tmp_dir).map(Some);
    }
    let lightweight_update = program.commands.iter().any(|command| {
        matches!(
            command,
            DataCommand::Update {
                lightweight: true,
                ..
            }
        )
    }) && program.commands.iter().all(|command| {
        matches!(
            command,
            DataCommand::Update {
                lightweight: true,
                ..
            } | DataCommand::Nothing
        )
    });
    let patchable = lightweight_update
        && program.commands.iter().all(|command| {
            let DataCommand::Update {
                assignments,
                derived,
                ..
            } = command
            else {
                return true;
            };
            assignments.iter().chain(derived).all(|(position, _)| {
                let column = &program.def.columns[*position];
                column.is_virtual_generated()
                    || locate(
                        &meta,
                        &column.name,
                        pending,
                        data_version(part.name),
                        version,
                        *position,
                    )
                    .is_some_and(|at| {
                        let stored = &meta.columns[at];
                        !stored.expired && stored.ty == column.data_type
                    })
            })
        });
    if patchable {
        return patch_rows(
            w, source, part, program, version, pending, tmp_dir, name, reader, old_mask, selected,
            cancel,
        );
    }
    let fills = Fills::default();
    let view = ColumnView {
        def: &program.def,
        fills: &fills,
        pending,
        upto: version,
    };
    // Every column a command reads or changes: what it changes stays whole in what it writes.
    let touched = program.touched();
    let nested = program.def.nested_groups();
    let columns = PartColumns::open(files, &reader, &view, part.name, &touched)?;
    let values = vec![Vec::new(); columns.stored.len()];
    let mut rows = RowReader {
        columns,
        values,
        width: program.def.columns.len(),
        observer: w.observer,
        table: &w.table.name,
    };

    let lightweight = program.commands.iter().all(|command| {
        matches!(
            command,
            DataCommand::Delete {
                lightweight: true,
                ..
            } | DataCommand::Nothing
        )
    });
    // A lightweight delete needs no preliminary search: its single selected pass only
    // builds a mask and hard-links the unchanged files, including when no row matches.
    if !lightweight
        && !touches_any_row(&mut rows, &reader, old_mask.as_deref(), program, &selected)?
    {
        return clone_part(w, source, part, name, tmp_dir).map(Some);
    }

    // The columns the commands assign, as the program's definition has them.
    let mut changed: Vec<usize> = Vec::new();
    for command in &program.commands {
        if let DataCommand::Update {
            assignments,
            derived,
            ..
        } = command
        {
            changed.extend(
                assignments
                    .iter()
                    .chain(derived)
                    .map(|(position, _)| *position),
            );
        }
    }
    // A `VIRTUAL` column reads through the row and has no file to write.
    changed.retain(|&position| !program.def.columns[position].is_virtual_generated());
    changed.sort_unstable();
    changed.dedup();
    let named: Vec<(String, DataType)> = changed
        .iter()
        .map(|&position| {
            let column = &program.def.columns[position];
            let in_part = locate(
                &meta,
                &column.name,
                pending,
                crate::columns::data_version(part.name),
                version,
                position,
            );
            (
                in_part.map_or_else(
                    || column.name.clone(),
                    |index| meta.columns[index].name.clone(),
                ),
                column.data_type.clone(),
            )
        })
        .collect();
    let dir_name = stage_dir(tmp_dir);
    let dir = part_dir(id, &dir_name);
    files.place_on_disk(&files.disk_of(&part_dir(id, &part.name.to_string()))?, &dir)?;
    files.create_dir(&dir)?;
    let mut writer = ColumnsWriter::create(files, &dir, &named, &w.settings)?;
    writer.set_column_codecs(&program.def, &changed)?;
    let mut buffers: Vec<ColumnBuffer> =
        named.iter().map(|(_, ty)| ColumnBuffer::new(ty)).collect();
    let mut marked = RoaringTreemap::new();
    let mut removed = RoaringTreemap::new();
    let mut skips = GranuleSkips::default();
    let mut assigned = Vec::new();
    let mut order: Vec<u32> = Vec::new();
    let mut touched_granules = Vec::new();
    let mut any_changed = false;
    let read: Vec<u64> = if changed.is_empty() {
        selected.clone()
    } else {
        (0..meta.granules).collect()
    };
    for granule in read {
        let candidate = selected.binary_search(&granule).is_ok();
        let count = reader.granule_rows(granule);
        let first = meta.layout().first(granule);
        rows.load(granule)?;
        skips.load(old_mask.as_deref(), first, count);
        buffers.iter_mut().for_each(ColumnBuffer::clear);
        let mut next_kept = skips.next_kept(0);
        for at in 0..count {
            let mut row = rows.take(at)?;
            // A removed row keeps its place in the columns, with what it had.
            if candidate && at == next_kept {
                match run_commands(
                    &program.commands,
                    &program.def,
                    &nested,
                    &mut row,
                    &mut assigned,
                )? {
                    Fate::Kept => {}
                    Fate::Changed => {
                        any_changed = true;
                        if !meta.indexes.is_empty() && touched_granules.last() != Some(&granule) {
                            touched_granules.push(granule);
                        }
                    }
                    Fate::Marked => {
                        marked.insert(first + at as u64);
                    }
                    Fate::Removed => {
                        removed.insert(first + at as u64);
                    }
                }
                next_kept = skips.next_kept(at + 1);
            }
            for (buffer, &position) in buffers.iter_mut().zip(&changed) {
                buffer.push(std::mem::replace(&mut row[position], Value::Null))?;
            }
        }
        if !changed.is_empty() {
            order.clear();
            order.extend(0..count as u32);
            writer.write_granule(&buffers, &order)?;
        }
        if cancel.is_some_and(Cancel::is_cancelled) {
            return Ok(None);
        }
    }
    let written = writer.finish()?;
    // Only rows the commands removed: what it wrote of the columns is what the part has.
    let new_columns = if any_changed {
        written.metas
    } else {
        for column in &written.metas {
            for stream in &column.streams {
                files.remove_file(&format!(
                    "{dir}/{}",
                    stream_file(&column.name, &stream.path)
                ))?;
                if stream.dict_bytes > 0 {
                    files
                        .remove_file(&format!("{dir}/{}", dict_file(&column.name, &stream.path)))?;
                }
            }
            files.remove_file(&format!("{dir}/{}", marks_file(&column.name)))?;
        }
        Vec::new()
    };
    let sync = w.settings.sync_on_insert;
    if sync && any_changed {
        for file in &written.open {
            file.sync()?;
        }
    }
    drop(written.open);

    // The part as the commands left it, but for the rows it must write anew without.
    let old_dir = part_dir(id, &part.name.to_string());
    let mut merged_columns = Vec::with_capacity(meta.columns.len() + new_columns.len());
    for column in &meta.columns {
        match new_columns.iter().find(|new| new.name == column.name) {
            Some(new) => merged_columns.push(new.clone()),
            None => {
                link_column(files, &old_dir, &dir, column, &column.name)?;
                merged_columns.push(column.clone());
            }
        }
    }
    for new in &new_columns {
        if !merged_columns.iter().any(|column| column.name == new.name) {
            merged_columns.push(new.clone());
        }
    }
    files.hard_link(
        &format!("{old_dir}/{PRIMARY_FILE}"),
        &format!("{dir}/{PRIMARY_FILE}"),
    )?;
    let mask_stays = marked.is_empty() && removed.is_empty();
    let mut mask = match &old_mask {
        Some(old) => &**old | &marked,
        None => marked,
    };
    mask |= &removed;
    let new_mask_len = if mask.is_empty() {
        0
    } else if mask_stays {
        files.hard_link(
            &format!("{old_dir}/{MASK_FILE}"),
            &format!("{dir}/{MASK_FILE}"),
        )?;
        mask_len(files, &old_dir, meta.deleted)?
    } else {
        // The union of two compressed bitmaps need not be compressed: one pass over the part's
        // containers makes it so, in the file and in the cache of every reader.
        mask.optimize();
        let len = write_mask(files, &format!("{dir}/{MASK_FILE}"), &mask, sync)?;
        notify(w, Point::MaskWritten);
        len
    };
    let mut patch = reader.patch()?.as_ref().clone();
    if any_changed {
        patch
            .columns
            .retain(|column| !named.iter().any(|(name, _)| name == &column.name));
    }
    patch.normalize();
    let patch_bytes = store_patch(files, &dir, &patch, sync)?;
    let mut staged = PartMeta {
        columns: merged_columns,
        deleted: mask.len(),
        patch_bytes,
        ..PartMeta::clone(&meta)
    };
    invalidate_indexes(&mut staged, &program.def, &changed, &touched_granules);
    skipping::link(files, &old_dir, &dir, &staged.indexes)?;
    let (staged, staged_len) = write_meta(files, &dir, staged, new_mask_len, sync)?;
    if removed.is_empty() {
        files.rename_dir(&dir, &part_dir(id, tmp_dir))?;
        notify(w, Point::PartWritten(Work::Mutation));
        return Ok(Some(PartEntry::of_meta(name, staged, staged_len)));
    }
    let stage = PartReader::open(files, &dir, w.table, w.key)?;
    let mask = (!mask.is_empty()).then(|| Arc::new(mask));
    let Some(finished) = rewrite_part(w, files, pending, stage, name, mask, tmp_dir, cancel)?
    else {
        return Ok(None);
    };
    let _ = files.remove_dir(&dir);
    notify(w, Point::PartWritten(Work::Mutation));
    if sync {
        finished.sync()?;
    }
    Ok(Some(finished.part.entry(name)))
}

/**
 * Whether the commands change or remove any row of the candidate `granules`. It stops at the
 * first such row, so a match early pays for one more granule, and a part without a match only
 * reads the columns its predicates need in those granules.
 *
 * # Errors
 *
 * The errors of reading the part and of evaluating the commands.
 */
fn touches_any_row(
    rows: &mut RowReader<'_>,
    reader: &PartReader<'_>,
    mask: Option<&RoaringTreemap>,
    program: &DataProgram,
    granules: &[u64],
) -> Result<bool> {
    let meta = reader.meta();
    let mut skips = GranuleSkips::default();
    let mut assigned = Vec::new();
    let nested = program.def.nested_groups();
    for &granule in granules {
        let count = reader.granule_rows(granule);
        let first = meta.layout().first(granule);
        skips.load(mask, first, count);
        let mut at = skips.next_kept(0);
        if at >= count {
            continue;
        }
        rows.load(granule)?;
        while at < count {
            let mut row = rows.take(at)?;
            if run_commands(
                &program.commands,
                &program.def,
                &nested,
                &mut row,
                &mut assigned,
            )? != Fate::Kept
            {
                return Ok(true);
            }
            at = skips.next_kept(at + 1);
        }
    }
    Ok(false)
}

/**
 * The new version of `part` with nothing changed: hard links and a new `meta`.
 *
 * # Errors
 *
 * `IO_ERROR` from the file store.
 */
fn clone_part(
    w: &TableWriter<'_>,
    source: &PartSource<'_>,
    part: &PartEntry,
    name: PartName,
    tmp_dir: &str,
) -> Result<PartEntry> {
    let meta = source.meta(part.name)?;
    let mask = link_part_files(w, source, part, tmp_dir, &meta)?;
    let files = source.files();
    let dir = part_dir(w.table.storage.table_id, tmp_dir);
    // Preserve the original part's modification timestamp when cloning unchanged files so
    // no-op mutations do not reset part age for merge selection or TTL delays.
    let (meta, len) = write_meta_with_timestamp(
        files,
        &dir,
        PartMeta::clone(&meta),
        mask,
        w.settings.sync_on_insert,
    )?;
    notify(w, Point::PartWritten(Work::Mutation));
    Ok(PartEntry::of_meta(name, meta, len))
}

/** Link the columns, primary key, mask, patch, and selected indexes of a part into its successor. */
fn link_part_files(
    w: &TableWriter<'_>,
    source: &PartSource<'_>,
    part: &PartEntry,
    tmp_dir: &str,
    meta: &PartMeta,
) -> Result<u64> {
    let files = source.files();
    let id = w.table.storage.table_id;
    let (old_dir, dir) = (part_dir(id, &part.name.to_string()), part_dir(id, tmp_dir));
    files.place_on_disk(&files.disk_of(&part_dir(id, &part.name.to_string()))?, &dir)?;
    files.create_dir(&dir)?;
    for column in &meta.columns {
        link_column(files, &old_dir, &dir, column, &column.name)?;
    }
    files.hard_link(
        &format!("{old_dir}/{PRIMARY_FILE}"),
        &format!("{dir}/{PRIMARY_FILE}"),
    )?;
    let mask = mask_len(files, &old_dir, meta.deleted)?;
    if mask > 0 {
        files.hard_link(
            &format!("{old_dir}/{MASK_FILE}"),
            &format!("{dir}/{MASK_FILE}"),
        )?;
    }
    link_patch(files, &old_dir, &dir, meta.patch_bytes)?;
    skipping::link(files, &old_dir, &dir, &meta.indexes)?;
    Ok(mask)
}

/** Delta produced by evaluating a transactional `UPDATE` or `DELETE` over one part. */
pub(crate) struct TxPartMutation {
    /** Physical rows deleted (or moved out via re-insert on non-patchable updates). */
    pub deleted_rows: RoaringTreemap,
    /** Sparse patch values for in-place patchable updates. */
    pub patch: Patch,
    /** Logical column indices modified in `patch`. */
    pub touched_columns: Vec<usize>,
    /** Physical granule numbers touched by `patch`. */
    pub touched_granules: RoaringTreemap,
    /** Full updated rows that could not be patched in-place (re-inserted into a staged part). */
    pub reinserted_rows: Vec<Row>,
    /** Number of rows modified or deleted in this part. */
    pub affected_rows: u64,
}

/**
 * Synchronously evaluate `program` (`UPDATE` or `DELETE`) over `part` through `source`
 * (which already includes the transaction's overlay masks and patches).
 *
 * Writes nothing to disk; returns the delta to merge into the transaction's private overlay.
 */
pub(crate) fn eval_tx_data_program(
    w: &TableWriter<'_>,
    source: &PartSource<'_>,
    part: &PartEntry,
    program: &DataProgram,
    pending: &[PendingCommand],
) -> Result<TxPartMutation> {
    let mut out = TxPartMutation {
        deleted_rows: RoaringTreemap::new(),
        patch: Patch::default(),
        touched_columns: Vec::new(),
        touched_granules: RoaringTreemap::new(),
        reinserted_rows: Vec::new(),
        affected_rows: 0,
    };
    if part.is_empty() {
        return Ok(out);
    }
    let ranges = key_ranges(program, w.key);
    if let Some(ranges) = &ranges
        && (ranges.is_empty() || !may_hold(w.key, ranges, part))
    {
        return Ok(out);
    }
    let reader = source
        .open(part.name, w.table, w.key)?
        .with_read_ahead(ReadAhead::Selected);
    let meta = source.meta(part.name)?;
    let old_mask = source.mask(part)?;
    let selected = granules_of(
        w.table,
        w.key,
        None,
        ranges.as_deref().unwrap_or_default(),
        &reader,
        part,
        old_mask.as_deref(),
    )?;
    if selected.is_empty() {
        return Ok(out);
    }

    // Collect every logical column assigned by any UPDATE command.
    let mut assigned_cols: Vec<usize> = Vec::new();
    for command in &program.commands {
        if let DataCommand::Update {
            assignments,
            derived,
            ..
        } = command
        {
            assigned_cols.extend(assignments.iter().chain(derived).map(|(p, _)| *p));
        }
    }
    assigned_cols.retain(|&p| !program.def.columns[p].is_virtual_generated());
    assigned_cols.sort_unstable();
    assigned_cols.dedup();

    // Check whether all updated columns can be stored as an in-place sparse patch on this part.
    let partition_cols: &[usize] = program
        .def
        .storage
        .partition_key
        .as_ref()
        .map_or(&[], |pk| pk.columns.as_slice());
    let can_patch_in_place = !assigned_cols.is_empty()
        && assigned_cols.iter().all(|&pos| {
            let col = &program.def.columns[pos];
            // Never patch sorting-key or partition-key columns in-place (breaks part sort order
            // or moves rows across physical partitions).
            !w.key.columns.contains(&pos)
                && !partition_cols.contains(&pos)
                && locate(
                    &meta,
                    &col.name,
                    pending,
                    data_version(part.name),
                    u64::MAX,
                    pos,
                )
                .is_some_and(|at| {
                    let stored = &meta.columns[at];
                    !stored.expired && stored.ty == col.data_type
                })
        });

    let needed_cols: Vec<usize> = if can_patch_in_place || assigned_cols.is_empty() {
        program.touched()
    } else {
        // Non-patchable update needs all stored columns to re-insert updated rows cleanly,
        // plus any virtual (`ALIAS`) columns read by predicates or assignments.
        let mut cols = program.touched();
        cols.extend((0..program.def.columns.len()).filter(|&c| program.def.stores_column(c)));
        cols.sort_unstable();
        cols.dedup();
        cols
    };

    let fills = Fills::default();
    let view = ColumnView {
        def: &program.def,
        fills: &fills,
        pending,
        upto: u64::MAX,
    };
    let columns = PartColumns::open(source.files(), &reader, &view, part.name, &needed_cols)?;
    let values = vec![Vec::new(); columns.stored.len()];
    let mut rows = RowReader {
        columns,
        values,
        width: program.def.columns.len(),
        observer: w.observer,
        table: &w.table.name,
    };
    let nested = program.def.nested_groups();
    let mut skips = GranuleSkips::default();
    let mut assigned = Vec::new();

    for granule in selected {
        let count = reader.granule_rows(granule);
        let first = meta.layout().first(granule);
        skips.load(old_mask.as_deref(), first, count);
        let mut at = skips.next_kept(0);
        if at >= count {
            continue;
        }
        rows.load(granule)?;
        while at < count {
            let mut row = rows.take(at)?;
            let phys = first + at as u64;
            match run_commands(
                &program.commands,
                &program.def,
                &nested,
                &mut row,
                &mut assigned,
            )? {
                Fate::Kept => {}
                Fate::Marked | Fate::Removed => {
                    out.affected_rows += 1;
                    out.deleted_rows.insert(phys);
                }
                Fate::Changed => {
                    out.affected_rows += 1;
                    if can_patch_in_place {
                        for &pos in &assigned_cols {
                            let col = &program.def.columns[pos];
                            if col.is_virtual_generated() {
                                continue;
                            }
                            let stored_idx = locate(
                                &meta,
                                &col.name,
                                pending,
                                data_version(part.name),
                                u64::MAX,
                                pos,
                            )
                            .expect("checked patchable above");
                            let stored_name = &meta.columns[stored_idx].name;
                            out.patch
                                .column_mut(stored_name, &col.data_type)
                                .rows
                                .push((phys, row[pos].clone()));
                        }
                        out.touched_granules.insert(granule);
                    } else {
                        out.deleted_rows.insert(phys);
                        out.reinserted_rows.push(row);
                    }
                }
            }
            at = skips.next_kept(at + 1);
        }
    }

    if !out.patch.is_empty() {
        out.patch.normalize();
        out.touched_columns = assigned_cols;
    }
    Ok(out)
}

/**
 * Materialize a successor part directory `tmp_dir` from `old_dir` (a base or staged part),
 * hard-linking all unchanged column/primary files and writing merged `mask`, merged `patch`,
 * updated `meta` (invalidating affected indexes), and synced files.
 */
#[allow(clippy::too_many_arguments)]
pub(crate) fn materialize_tx_part(
    files: &dyn FileStore,
    table: &coordinator_catalog::TableDef,
    table_id: u128,
    old_dir: &str,
    tmp_dir: &str,
    final_name: PartName,
    tx_mask: Option<&RoaringTreemap>,
    tx_patch: Option<&Patch>,
    touched_columns: &[usize],
    touched_granules: &RoaringTreemap,
    sync: bool,
) -> Result<PartEntry> {
    let dir = part_dir(table_id, tmp_dir);
    files.place_on_disk(&files.disk_of(old_dir)?, &dir)?;
    files.create_dir(&dir)?;
    let meta = PartMeta::read(files, old_dir)?;

    for column in &meta.columns {
        link_column(files, old_dir, &dir, column, &column.name)?;
    }
    files.hard_link(
        &format!("{old_dir}/{PRIMARY_FILE}"),
        &format!("{dir}/{PRIMARY_FILE}"),
    )?;

    // Merge delete mask if needed.
    let new_mask_len;
    let new_deleted;
    if let Some(delta_mask) = tx_mask.filter(|m| !m.is_empty()) {
        let mut combined = if meta.deleted > 0 {
            let base = crate::mask::read_mask(
                files,
                &format!("{old_dir}/{MASK_FILE}"),
                meta.rows,
                meta.deleted,
            )?;
            &base | delta_mask
        } else {
            delta_mask.clone()
        };
        combined.optimize();
        new_deleted = combined.len();
        new_mask_len = write_mask(files, &format!("{dir}/{MASK_FILE}"), &combined, sync)?;
    } else if meta.deleted > 0 {
        new_deleted = meta.deleted;
        new_mask_len = mask_len(files, old_dir, meta.deleted)?;
        if new_mask_len > 0 {
            files.hard_link(
                &format!("{old_dir}/{MASK_FILE}"),
                &format!("{dir}/{MASK_FILE}"),
            )?;
        }
    } else {
        new_deleted = 0;
        new_mask_len = 0;
    }

    // Merge sparse patch if needed.
    let new_patch_bytes = if let Some(delta_patch) = tx_patch.filter(|p| !p.is_empty()) {
        let merged = if meta.patch_bytes > 0 {
            let base =
                crate::patch::read_patch(files, &format!("{old_dir}/{PATCH_FILE}"), meta.rows)?;
            base.merge_overlay(delta_patch)
        } else {
            delta_patch.clone()
        };
        store_patch(files, &dir, &merged, sync)?
    } else {
        link_patch(files, old_dir, &dir, meta.patch_bytes)?;
        meta.patch_bytes
    };

    let mut next_meta = PartMeta {
        deleted: new_deleted,
        patch_bytes: new_patch_bytes,
        ..meta
    };
    if tx_patch.is_some_and(|p| !p.is_empty()) {
        let granules_vec: Vec<u64> = touched_granules.iter().collect();
        invalidate_indexes(&mut next_meta, table, touched_columns, &granules_vec);
    }
    if tx_mask.is_some_and(|m| !m.is_empty()) || tx_patch.is_some_and(|p| !p.is_empty()) {
        // Drop pre-aggregated/ordered projections on parts modified by lightweight masks/patches.
        next_meta.indexes.retain(|idx| idx.projection_rows == 0);
    }
    skipping::link(files, old_dir, &dir, &next_meta.indexes)?;
    let (written_meta, meta_len) = write_meta(files, &dir, next_meta, new_mask_len, sync)?;
    if sync {
        files.sync_dir(&dir)?;
    }
    Ok(PartEntry::of_meta(final_name, written_meta, meta_len))
}

/** Create an empty covering part for transactional `TRUNCATE` over existing active parts. */
pub(crate) fn write_empty_covering_part(
    files: &dyn FileStore,
    shape: &crate::parts::TableShape,
    tmp_dir: &str,
    name: PartName,
    partition: crate::partition::PartPartitionMeta,
    sync: bool,
) -> Result<PartEntry> {
    let dir = part_dir(shape.def.storage.table_id, tmp_dir);
    let disk = files.disk_for_policy(&shape.settings.storage_policy)?;
    let writer = crate::part::writer::PartWriter::create(
        files,
        &dir,
        &shape.def,
        &shape.key,
        &shape.settings,
        &disk,
    )?
    .with_partition(partition);
    let finished = writer.finish()?;
    if sync {
        finished.sync()?;
    }
    Ok(finished.part.entry(name))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::Key;
    use crate::part::writer::PartWriter;
    use crate::patch::PatchColumn;
    use crate::settings::Settings;
    use coordinator_catalog::{SortingKey, TableDef};
    use coordinator_files::MemFiles;
    use coordinator_sql::{Statement, parse};

    fn test_table() -> TableDef {
        let sql = "CREATE TABLE t(k Int64, a Int32, b Int32)";
        let Statement::CreateTable(stmt) = &parse(sql).unwrap().statements[0] else {
            unreachable!()
        };
        let mut def = coordinator_catalog::table_def_from_ast(stmt, None).unwrap();
        def.storage.table_id = 7;
        def.storage.sorting_key = Some(SortingKey {
            columns: vec![0],
            primary_len: 1,
        });
        def
    }

    fn write_patched_part(files: &MemFiles, table: &TableDef, key: &Key) -> PartEntry {
        let dir = part_dir(table.storage.table_id, "all_1_1_0");
        let mut writer =
            PartWriter::create(files, &dir, table, key, &Settings::default(), "default").unwrap();
        let mut columns: Vec<ColumnBuffer> = table
            .columns
            .iter()
            .map(|c| ColumnBuffer::new(&c.data_type))
            .collect();
        for row in [
            [Value::Int64(1), Value::Int64(10), Value::Int64(100)],
            [Value::Int64(2), Value::Int64(20), Value::Int64(200)],
        ] {
            for (column, value) in columns.iter_mut().zip(row) {
                column.push(value).unwrap();
            }
        }
        writer.write_granule(&columns, &[0, 1]).unwrap();
        let finished = writer.finish().unwrap();
        let patch = Patch {
            columns: vec![
                Arc::new(PatchColumn {
                    name: "a".into(),
                    ty: DataType::Int32,
                    rows: vec![(0, Value::Int64(99))],
                }),
                Arc::new(PatchColumn {
                    name: "b".into(),
                    ty: DataType::Int32,
                    rows: vec![(1, Value::Int64(250))],
                }),
            ],
        };
        let patch_bytes = store_patch(files, &dir, &patch, false).unwrap();
        let mut meta = PartMeta::read(files, &dir).unwrap();
        meta.patch_bytes = patch_bytes;
        let (meta, len) = write_meta(files, &dir, meta, 0, false).unwrap();
        let _ = finished;
        PartEntry::of_meta(PartName::new_block(1), meta, len)
    }

    #[test]
    fn mutate_columns_keeps_patch_consistent_on_modify_and_rename() {
        let files = MemFiles::new();
        let table = test_table();
        let key = Key::of(&table).unwrap();
        let entry = write_patched_part(&files, &table, &key);
        let fills = Fills::default();
        let ttl = crate::ttl::Ttls::default();
        let partitions = crate::partition::Partitions::default();
        let indexes = crate::part::skipping::Programs::default();
        let writer = TableWriter {
            table: &table,
            key: &key,
            settings: Settings::default(),
            merge_mode: &crate::merge_mode::ResolvedMergeMode::Standard,
            stored: &[0, 1, 2],
            fills: &fills,
            ttl: &ttl,
            partitions: &partitions,
            indexes: &indexes,
            observer: None,
        };
        let source = PartSource::new(&files, table.storage.table_id);

        // Modify + rename the same column: `a` is converted (materializing its patch) and
        // renamed to `b`, overwriting `b` without leaving a stale Int32 patch on `b`.
        let commands = vec![
            ColumnCommand::Modify {
                name: "a".into(),
                ty: DataType::Int64,
            },
            ColumnCommand::Rename {
                from: "a".into(),
                to: "b".into(),
            },
        ];
        let next = mutate_part(
            &writer,
            &source,
            &entry,
            2,
            &MutationBody::Columns(commands),
            &[],
            "tmp_mod_rename",
            None,
        )
        .unwrap()
        .expect("not cancelled");
        let dir = part_dir(table.storage.table_id, &next.tmp_dir);
        let reader = PartReader::open(&files, &dir, &table, &key).unwrap();
        assert!(reader.patch().unwrap().is_empty());
        let col_b = reader.meta().find_column("b", 1).unwrap();
        assert_eq!(reader.meta().columns[col_b].ty, DataType::Int64);
        let mut values = Vec::new();
        reader
            .column(col_b)
            .unwrap()
            .read_granule(0, &mut values)
            .unwrap();
        assert_eq!(values, vec![Value::Int64(99), Value::Int64(20)]);

        // Rename `a` over existing patched `b`: drops `b`'s patch and keeps `a`'s under `b`.
        let next = mutate_part(
            &writer,
            &source,
            &entry,
            3,
            &MutationBody::Columns(vec![ColumnCommand::Rename {
                from: "a".into(),
                to: "b".into(),
            }]),
            &[],
            "tmp_rename_overwrite",
            None,
        )
        .unwrap()
        .expect("not cancelled");
        let dir = part_dir(table.storage.table_id, &next.tmp_dir);
        let reader = PartReader::open(&files, &dir, &table, &key).unwrap();
        let patch = reader.patch().unwrap();
        assert_eq!(patch.columns.len(), 1);
        assert_eq!(patch.columns[0].name, "b");
        let col_b = reader.meta().find_column("b", 1).unwrap();
        let mut values = Vec::new();
        reader
            .column(col_b)
            .unwrap()
            .read_granule(0, &mut values)
            .unwrap();
        assert_eq!(values, vec![Value::Int64(99), Value::Int64(20)]);
    }
}
