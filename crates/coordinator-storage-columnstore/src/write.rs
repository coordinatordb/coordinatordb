/*!
 * The write side of `ColumnStore`: what one statement keeps of a table it writes
 * ([`TableWrite`]) and how its rows become parts.
 *
 * `INSERT` is atomic by statement: every `max_insert_batch_rows` rows, and at
 * the statement's end, the buffered rows are sorted and written under temporary names.
 * The complete set is published in one snapshot change only after the whole statement succeeds.
 */

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use coordinator_catalog::TableDef;
use coordinator_columns::{Block, ColumnBuffer};
use coordinator_files::{FileStore, QueryIo};
use coordinator_storage::PartitionProgram;
use coordinator_types::{DataType, Error, ErrorCode, Result, Row, Value};

use crate::columns::Fills;
use crate::key::{Key, compare_key_rows};
use crate::observer::{Observer, Point, Work};
use crate::part::writer::{PartWriter, WrittenPart};
use crate::part::{PartName, part_dir};
use crate::partition::{
    PartPartitionMeta, PartitionId, Partitions, format_partition_id, observe_minmax,
};
use crate::parts::{NewPart, PartSet, PublishTo, TableShape, next_tmp};
use crate::settings::Settings;

/** Everything a write of one table needs to reach: its definition, key, and observer. */
pub struct TableWriter<'t> {
    pub table: &'t TableDef,
    pub key: &'t Key,
    pub settings: Settings,
    pub merge_mode: &'t crate::merge_mode::ResolvedMergeMode,
    pub stored: &'t [usize],
    pub fills: &'t Fills,
    pub ttl: &'t crate::ttl::Ttls,
    pub partitions: &'t Partitions,
    pub(crate) indexes: &'t crate::part::skipping::Programs,
    pub observer: Option<&'t dyn Observer>,
}

impl<'t> TableWriter<'t> {
    /** What a write of the table `shape` reaches, by its own settings. */
    pub fn of(shape: &'t TableShape, observer: Option<&'t dyn Observer>) -> TableWriter<'t> {
        TableWriter {
            table: &shape.def,
            key: &shape.key,
            settings: shape.settings.clone(),
            merge_mode: &shape.merge_mode,
            stored: &shape.stored,
            fills: &shape.fills,
            ttl: &shape.ttl,
            partitions: &shape.partitions,
            indexes: &shape.indexes,
            observer,
        }
    }

    /** How a publication of this table is checked, observed, and made durable. */
    pub fn publish_to(&self) -> PublishTo<'_> {
        if let Some(io) = QueryIo::current() {
            io.set_recovery_avoid_sync(
                !(self.settings.sync_on_insert || self.settings.sync_on_rename),
            );
        }
        PublishTo {
            table: &self.table.name,
            observer: self.observer,
            sync_dir: self.settings.sync_on_rename,
            sync_file: self.settings.sync_on_insert,
            metadata_revision: self.table.storage.metadata_revision,
        }
    }
}

/** Buffered rows accumulating for one physical partition within a statement. */
struct PartitionBuffer {
    buffer: Vec<ColumnBuffer>,
    rows: usize,
    partition_values: Vec<Value>,
    col_minmax: Vec<(Option<Value>, Option<Value>)>,
}

impl PartitionBuffer {
    fn new(w: &TableWriter<'_>, partition_values: Vec<Value>, col_count: usize) -> Self {
        Self {
            buffer: w
                .stored
                .iter()
                .map(|&position| ColumnBuffer::new(&w.table.columns[position].data_type))
                .collect(),
            rows: 0,
            partition_values,
            col_minmax: vec![(None, None); col_count],
        }
    }

    fn push_row(&mut self, w: &TableWriter<'_>, row: &mut Row) -> Result<()> {
        for (i, &position) in w.stored.iter().enumerate() {
            if let Err(e) = self.buffer[i].push(std::mem::replace(&mut row[position], Value::Null))
            {
                for column in &mut self.buffer[..i] {
                    column.truncate(self.rows);
                }
                return Err(e.with_context(format_args!(
                    "column {} of table {}",
                    w.table.columns[position].name, w.table.name
                )));
            }
        }
        self.rows += 1;
        Ok(())
    }
}

/** What the running statement has written to one table. */
pub struct TableWrite {
    /** Partitions already checked against `part_limit` in this statement. */
    checked_partitions: HashSet<PartitionId>,
    /** Cached compiled partition program (`Some(None)` for unpartitioned tables). */
    program: Option<Option<Arc<PartitionProgram>>>,
    /** Fast-path unpartitioned buffer (used when `PARTITION BY` is absent or empty). */
    buffer: Vec<ColumnBuffer>,
    /** Partitioned buffers keyed by canonical [`PartitionId`]. */
    partitioned: BTreeMap<PartitionId, PartitionBuffer>,
    /** Distinct partitions touched across the entire statement (enforces `max_partitions_per_insert_block`). */
    seen_partitions: HashSet<PartitionId>,
    /** Total rows currently buffered across all buffers. */
    buffered: usize,
    /** Complete parts awaiting the statement's single publication. */
    staged: Vec<NewPart>,
}

impl TableWrite {
    /** The write of a statement of `w`, before its first row. */
    pub fn new(w: &TableWriter<'_>) -> TableWrite {
        let is_partitioned = w
            .table
            .storage
            .partition_key
            .as_ref()
            .is_some_and(|pk| !pk.exprs.is_empty());
        TableWrite {
            checked_partitions: HashSet::new(),
            program: if is_partitioned { None } else { Some(None) },
            buffer: if is_partitioned {
                Vec::new()
            } else {
                w.stored
                    .iter()
                    .map(|&position| ColumnBuffer::new(&w.table.columns[position].data_type))
                    .collect()
            },
            partitioned: BTreeMap::new(),
            seen_partitions: HashSet::new(),
            buffered: 0,
            staged: Vec::new(),
        }
    }

    fn ensure_program(
        &mut self,
        w: &TableWriter<'_>,
        files: &dyn FileStore,
    ) -> Result<Option<Arc<PartitionProgram>>> {
        if let Some(prog) = &self.program {
            return Ok(prog.clone());
        }
        let compiled = w.partitions.get(files, w.table)?;
        self.program = Some(compiled.clone());
        Ok(compiled)
    }

    fn check_part_limit(
        &mut self,
        w: &TableWriter<'_>,
        files: &dyn FileStore,
        set: &Arc<PartSet>,
        partition: &PartitionId,
    ) -> Result<()> {
        if self.checked_partitions.contains(partition) {
            return Ok(());
        }
        let parts = set.active_count_in_partition(files, partition)?;
        if parts >= w.settings.part_limit {
            return Err(Error::new(
                ErrorCode::TooManyParts,
                format!(
                    "table {} partition {} has {parts} parts, as many as its part_limit setting ({}) allows: \
                     merge them with OPTIMIZE TABLE",
                    w.table.name,
                    partition.as_str(),
                    w.settings.part_limit
                ),
            ));
        }
        self.checked_partitions.insert(*partition);
        Ok(())
    }

    /**
     * Buffer `row`, a whole row of the table; once `max_insert_batch_rows` rows are buffered
     * they are sorted and staged as one part per touched partition. Each partition's active
     * part count is checked against `part_limit` on its first row.
     */
    pub fn push(
        &mut self,
        w: &TableWriter<'_>,
        files: &dyn FileStore,
        set: &Arc<PartSet>,
        mut row: Row,
    ) -> Result<()> {
        if row.len() != w.table.columns.len() {
            return Err(Error::internal(format!(
                "a row of {} values written to table {} of {} columns",
                row.len(),
                w.table.name,
                w.table.columns.len()
            )));
        }
        if let Some(program) = self.ensure_program(w, files)? {
            let mut pvalues = Vec::with_capacity(program.exprs.len());
            for expr in &program.exprs {
                pvalues.push(expr.eval(&row)?);
            }
            let pid = format_partition_id(&pvalues, &program.data_types);
            if !self.seen_partitions.contains(&pid) {
                let limit = w.settings.max_partitions_per_insert_block;
                if limit > 0 && self.seen_partitions.len() as u64 >= limit {
                    return Err(Error::new(
                        ErrorCode::TooManyPartitions,
                        format!(
                            "INSERT into table {} exceeds max_partitions_per_insert_block ({limit})",
                            w.table.name
                        ),
                    ));
                }
                self.check_part_limit(w, files, set, &pid)?;
                self.seen_partitions.insert(pid);
            }
            let entry = self
                .partitioned
                .entry(pid)
                .or_insert_with(|| PartitionBuffer::new(w, pvalues, program.columns.len()));
            for (slot, &col_pos) in entry.col_minmax.iter_mut().zip(program.columns.iter()) {
                observe_minmax(slot, &w.table.columns[col_pos].data_type, &row[col_pos]);
            }
            entry.push_row(w, &mut row)?;
        } else {
            self.check_part_limit(w, files, set, &PartitionId::ALL)?;
            for (i, &position) in w.stored.iter().enumerate() {
                if let Err(e) =
                    self.buffer[i].push(std::mem::replace(&mut row[position], Value::Null))
                {
                    // The row goes in whole or not at all.
                    for column in &mut self.buffer[..i] {
                        column.truncate(self.buffered);
                    }
                    return Err(e.with_context(format_args!(
                        "column {} of table {}",
                        w.table.columns[position].name, w.table.name
                    )));
                }
            }
        }
        self.buffered += 1;
        if self.buffered >= w.settings.max_insert_batch_rows {
            self.write_block(w, files)?;
        }
        Ok(())
    }

    /**
     * Append a canonical table-schema [`Block`], extending columnar buffers directly on
     * unpartitioned tables without per-row `Vec<Value>` materialization.
     */
    pub fn push_block(
        &mut self,
        w: &TableWriter<'_>,
        files: &dyn FileStore,
        set: &Arc<PartSet>,
        block: &Block,
    ) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }
        if block.schema().len() != w.table.columns.len() {
            return Err(Error::internal(format!(
                "a block of {} columns written to table {} of {} columns",
                block.schema().len(),
                w.table.name,
                w.table.columns.len()
            )));
        }
        if let Some(program) = self.ensure_program(w, files)? {
            let mut row = vec![Value::Null; w.table.columns.len()];
            for row_idx in 0..block.rows() {
                block.fill_row(row_idx, &mut row)?;
                let mut pvalues = Vec::with_capacity(program.exprs.len());
                for expr in &program.exprs {
                    pvalues.push(expr.eval(&row)?);
                }
                let pid = format_partition_id(&pvalues, &program.data_types);
                if !self.seen_partitions.contains(&pid) {
                    let limit = w.settings.max_partitions_per_insert_block;
                    if limit > 0 && self.seen_partitions.len() as u64 >= limit {
                        return Err(Error::new(
                            ErrorCode::TooManyPartitions,
                            format!(
                                "INSERT into table {} exceeds max_partitions_per_insert_block ({limit})",
                                w.table.name
                            ),
                        ));
                    }
                    self.check_part_limit(w, files, set, &pid)?;
                    self.seen_partitions.insert(pid);
                }
                let entry = self
                    .partitioned
                    .entry(pid)
                    .or_insert_with(|| PartitionBuffer::new(w, pvalues, program.columns.len()));
                for (slot, &col_pos) in entry.col_minmax.iter_mut().zip(program.columns.iter()) {
                    observe_minmax(slot, &w.table.columns[col_pos].data_type, &row[col_pos]);
                }
                entry.push_row(w, &mut row)?;
                self.buffered += 1;
                if self.buffered >= w.settings.max_insert_batch_rows {
                    self.write_block(w, files)?;
                }
            }
            return Ok(());
        }

        self.check_part_limit(w, files, set, &PartitionId::ALL)?;
        let total_rows = block.rows();
        let mut offset = 0;
        while offset < total_rows {
            let room = w
                .settings
                .max_insert_batch_rows
                .saturating_sub(self.buffered)
                .max(1);
            let take = (total_rows - offset).min(room);
            let chunk_range = offset..offset + take;
            let rows_before = self.buffered;
            for (i, &position) in w.stored.iter().enumerate() {
                let col = block.column(position)?.slice(chunk_range.clone());
                if let Err(e) = self.buffer[i].extend_column(&col) {
                    for column in &mut self.buffer[..i] {
                        column.truncate(rows_before);
                    }
                    return Err(e.with_context(format_args!(
                        "column {} of table {}",
                        w.table.columns[position].name, w.table.name
                    )));
                }
            }
            self.buffered += take;
            offset += take;
            if self.buffered >= w.settings.max_insert_batch_rows {
                self.write_block(w, files)?;
            }
        }
        Ok(())
    }

    /**
     * Sort the buffered rows by the key and stage them as complete temporary parts (one per
     * touched partition). Block numbers are reserved later at publication.
     */
    fn write_block(&mut self, w: &TableWriter<'_>, files: &dyn FileStore) -> Result<()> {
        if self.buffered == 0 {
            return Ok(());
        }
        let id = w.table.storage.table_id;
        if let Some(Some(program)) = &self.program {
            let value_types = program.data_types.clone();
            let col_types: Vec<DataType> = program
                .columns
                .iter()
                .map(|&pos| w.table.columns[pos].data_type.clone())
                .collect();
            let pending = std::mem::take(&mut self.partitioned);
            self.buffered = 0;
            for (pid, pbuf) in pending {
                if pbuf.rows == 0 {
                    continue;
                }
                let tmp_dir = PartName::tmp_insert_partition(&pid, next_tmp());
                let dir = part_dir(id, &tmp_dir);
                let order = sort_permutation(w, &pbuf.buffer, pbuf.rows);
                let pmeta = PartPartitionMeta::new(
                    pbuf.partition_values,
                    value_types.clone(),
                    pbuf.col_minmax,
                    col_types.clone(),
                );
                let written = write_part(w, files, &dir, &pbuf.buffer, &order, pmeta);
                let part = match written {
                    Ok(part) => part,
                    Err(e) => {
                        let _ = files.remove_dir(&dir);
                        return Err(e);
                    }
                };
                self.staged.push(NewPart {
                    tmp_dir,
                    entry: part.entry(PartName::new_partition_block(pid, 0)),
                });
            }
            return Ok(());
        }

        let tmp_dir = PartName::tmp_insert(next_tmp());
        let dir = part_dir(id, &tmp_dir);
        let order = sort_permutation(w, &self.buffer, self.buffered);
        let written = write_part(
            w,
            files,
            &dir,
            &self.buffer,
            &order,
            PartPartitionMeta::default(),
        );
        for column in &mut self.buffer {
            column.clear();
        }
        self.buffered = 0;
        let part = match written {
            Ok(part) => part,
            Err(e) => {
                let _ = files.remove_dir(&dir);
                return Err(e);
            }
        };
        // The name is the placeholder a block number replaces at the group publication.
        self.staged.push(NewPart {
            tmp_dir,
            entry: part.entry(PartName::new_block(0)),
        });
        Ok(())
    }

    /**
     * Stage the rest of the buffer and publish all parts of the statement together.
     *
     * # Errors
     *
     * The errors of writing and publishing; pre-commit failures remove every staged part.
     */
    pub fn finish(
        &mut self,
        w: &TableWriter<'_>,
        files: &dyn FileStore,
        set: &Arc<PartSet>,
    ) -> Result<()> {
        if let Err(error) = self.write_block(w, files) {
            self.abort(w, files);
            return Err(error);
        }
        set.publish_insert(files, w.publish_to(), std::mem::take(&mut self.staged))
    }

    /**
     * Stage the rest of the buffer and return all unpublished parts for a transaction overlay
     * without publishing them to `PartSet` yet.
     */
    pub fn finish_staged(
        &mut self,
        w: &TableWriter<'_>,
        files: &dyn FileStore,
    ) -> Result<Vec<NewPart>> {
        if let Err(error) = self.write_block(w, files) {
            self.abort(w, files);
            return Err(error);
        }
        Ok(std::mem::take(&mut self.staged))
    }

    /** The statement failed: drop its buffer and every part that was never published. */
    pub fn abort(&mut self, w: &TableWriter<'_>, files: &dyn FileStore) {
        self.buffered = 0;
        for column in &mut self.buffer {
            column.clear();
        }
        self.partitioned.clear();
        for part in self.staged.drain(..) {
            let _ = files.remove_dir(&part_dir(w.table.storage.table_id, &part.tmp_dir));
        }
    }
}

/** Tell the engine's observer, if it has one, that `point` was reached. */
pub(crate) fn notify(w: &TableWriter<'_>, point: Point) {
    if let Some(observer) = w.observer {
        observer.reached(&w.table.name, point);
    }
}

/**
 * The order of the `rows` buffered rows by the table's sorting key, as indexes into the
 * buffer; rows with equal keys keep the order they came in (a stable sort, as the engine
 * sorts a block it inserts).
 */
fn sort_permutation(w: &TableWriter<'_>, buffer: &[ColumnBuffer], rows: usize) -> Vec<u32> {
    let mut order: Vec<u32> = (0..rows as u32).collect();
    let key: Vec<&ColumnBuffer> = w
        .key
        .columns
        .iter()
        .filter_map(|c| w.stored.iter().position(|s| s == c).map(|i| &buffer[i]))
        .collect();
    if key.is_empty() {
        return order;
    }
    order.sort_by(|&a, &b| {
        for column in &key {
            let ordering = compare_key_rows(column, a as usize, column, b as usize);
            if ordering.is_ne() {
                return ordering;
            }
        }
        std::cmp::Ordering::Equal
    });
    order
}

/**
 * Write the rows of `buffer` in the order `order` as a part in the directory `dir`, a
 * granule at a time, durable when `sync_on_insert` says so.
 *
 * # Errors
 *
 * The errors of [`PartWriter`].
 */
fn write_part(
    w: &TableWriter<'_>,
    files: &dyn FileStore,
    dir: &str,
    buffer: &[ColumnBuffer],
    order: &[u32],
    partition: PartPartitionMeta,
) -> Result<WrittenPart> {
    let ttl = w.ttl.get(files, w.table)?;
    let disk = files.disk_for_policy(&w.settings.storage_policy)?;
    let mut writer = PartWriter::create(files, dir, w.table, w.key, &w.settings, &disk)?
        .with_ttl(ttl, w.table)
        .with_partition(partition)
        .with_indexes(w.indexes.get(files, w.table)?)?;
    for rows in order.chunks(w.settings.index_step) {
        writer.write_granule(buffer, rows)?;
    }
    let finished = writer.finish()?;
    notify(w, Point::PartWritten(Work::Insert));
    if w.settings.sync_on_insert {
        finished.sync()?;
    }
    notify(w, Point::PartSynced(Work::Insert));
    Ok(finished.part)
}

#[cfg(test)]
mod tests {
    use coordinator_catalog::SortingKey;
    use coordinator_sql::{Statement, parse};

    use super::*;
    use crate::parts::PartSets;
    use crate::testfiles::LoggedFiles;

    /** `t(k Int64)` sorted by `k`, table id 7. */
    fn table() -> TableDef {
        let sql = "CREATE TABLE t(k Int64)";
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

    /** An `INSERT` of one row with the two fsync settings: its events. */
    fn events_of(sync_files: bool, sync_directory: bool) -> Vec<String> {
        let files = LoggedFiles::default();
        files
            .create_dir("store/000/00000000-0000-0000-0000-000000000007")
            .unwrap();
        let table = table();
        let key = Key::of(&table).unwrap();
        let settings = Settings {
            sync_on_insert: sync_files,
            sync_on_rename: sync_directory,
            ..Settings::default()
        };
        let fills = Fills::default();
        let ttl = crate::ttl::Ttls::default();
        let partitions = Partitions::default();
        let writer = TableWriter {
            table: &table,
            key: &key,
            settings,
            merge_mode: &crate::merge_mode::ResolvedMergeMode::Standard,
            stored: &[0],
            fills: &fills,
            ttl: &ttl,
            partitions: &partitions,
            indexes: &Default::default(),
            observer: None,
        };
        let set = files.caches().get::<PartSets>().get(7);
        let mut write = TableWrite::new(&writer);
        write
            .push(&writer, &files, &set, vec![Value::Int64(1)])
            .unwrap();
        write.finish(&writer, &files, &set).unwrap();
        files.take_events()
    }

    /** `events` with the temporary directory in them, of the name `tmp_<kind>_...`, as `TMP`. */
    fn named_tmp(events: &[String], kind: &str) -> Vec<String> {
        let tmp = events.iter().find_map(|event| {
            let at = event.find(kind)?;
            event[at..].split(['/', ' ']).next().map(str::to_string)
        });
        let tmp = tmp.expect("a temporary directory");
        events
            .iter()
            .map(|event| event.replace(&tmp, "TMP"))
            .collect()
    }

    #[test]
    fn nothing_is_synced_with_the_settings_off() {
        assert_eq!(
            named_tmp(&events_of(false, false), "tmp_insert_"),
            [
                "rename store/000/00000000-0000-0000-0000-000000000007/TMP store/000/00000000-0000-0000-0000-000000000007/all_1_1_0"
            ]
        );
    }

    #[test]
    fn the_directory_is_synced_after_the_rename_with_sync_on_rename() {
        assert_eq!(
            named_tmp(&events_of(false, true), "tmp_insert_"),
            [
                "rename store/000/00000000-0000-0000-0000-000000000007/TMP store/000/00000000-0000-0000-0000-000000000007/all_1_1_0",
                "sync_dir store/000/00000000-0000-0000-0000-000000000007"
            ]
        );
    }

    /** Every file a new part has, then its directory, reach the disk before its name does. */
    #[test]
    fn a_part_is_durable_before_its_rename_with_sync_on_insert() {
        let mut insert = named_tmp(&events_of(true, false), "tmp_insert_");
        assert_eq!(
            insert.pop().unwrap(),
            "rename store/000/00000000-0000-0000-0000-000000000007/TMP store/000/00000000-0000-0000-0000-000000000007/all_1_1_0"
        );
        assert_eq!(
            insert.pop().unwrap(),
            "sync_dir store/000/00000000-0000-0000-0000-000000000007/TMP"
        );
        insert.sort();
        insert.dedup();
        assert_eq!(
            insert,
            [
                "sync store/000/00000000-0000-0000-0000-000000000007/TMP/k.bin",
                "sync store/000/00000000-0000-0000-0000-000000000007/TMP/k.mrk",
                "sync store/000/00000000-0000-0000-0000-000000000007/TMP/meta",
                "sync store/000/00000000-0000-0000-0000-000000000007/TMP/primary.idx"
            ]
        );
    }
}
