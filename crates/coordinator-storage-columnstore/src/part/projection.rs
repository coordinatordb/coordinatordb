/*! Immutable projection pages. Ordered pages store alternate keys and physical row
 * addresses. Aggregate pages cover one physical granule each, so a damaged page can be
 * replaced by exactly its original rows while the rest of the projection remains usable. */

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use coordinator_blocks::{Method, read_block, write_block};
use coordinator_catalog::{ProjectionAggregateKind, ProjectionDef, TableDef};
use coordinator_fileformat::leb128::{read_var_uint, write_var_uint};
use coordinator_fileformat::value_codec::{read_value, write_value};
use coordinator_files::{FileStore, StoreFile};
use coordinator_storage::{Cancel, LiteralKeyRange, ProjectionRange, ScanMetrics};
use coordinator_types::{DataType, Error, Result, Row, Value, value_bytes};
use roaring::RoaringTreemap;

use super::meta::{IndexMeta, PartMeta};
use super::reader::PartReader;
use super::skipping::file_names;
use crate::key::{compare_key_values, compare_keys};
use crate::scan::OwnedRange;

const ORDERED_PAGE_ROWS: usize = 256;
const SORTED_PART_VERSION: u8 = 1;
const SORT_RUN_BYTES: usize = 8 * 1024 * 1024;
const SORT_PAGE_BYTES: usize = 256 * 1024;
const SORT_FAN_IN: usize = 8;

pub(crate) fn inputs(def: &ProjectionDef) -> impl Iterator<Item = usize> + '_ {
    def.keys
        .iter()
        .copied()
        .chain(def.aggregates.iter().filter_map(|agg| agg.column))
}

fn key_types(table: &TableDef, def: &ProjectionDef) -> Vec<DataType> {
    def.keys
        .iter()
        .map(|&p| table.columns[p].data_type.clone())
        .collect()
}

pub(crate) struct ProjectionWriter {
    pub def: ProjectionDef,
    types: Vec<DataType>,
    records: Vec<Row>,
    count_nullable: Vec<bool>,
    groups: HashMap<Row, usize>,
    scratch: Row,
    data: Box<dyn StoreFile>,
    marks: Box<dyn StoreFile>,
    directory: Vec<u8>,
    meta: IndexMeta,
    granule: u64,
    previous_bounds: Option<(Row, Row)>,
    pages: u64,
}

impl ProjectionWriter {
    pub fn new(
        files: &dyn FileStore,
        dir: &str,
        table: &TableDef,
        def: &ProjectionDef,
    ) -> Result<Self> {
        let (data, marks) = file_names(def.id);
        Ok(Self {
            def: def.clone(),
            types: key_types(table, def),
            records: Vec::new(),
            groups: HashMap::new(),
            scratch: Vec::new(),
            count_nullable: def
                .aggregates
                .iter()
                .map(|agg| {
                    agg.column.is_some_and(|p| {
                        let ty = &table.columns[p].data_type;
                        ty.is_nullable_or_lc_nullable() || ty.is_only_null()
                    })
                })
                .collect(),
            data: files.create(&format!("{dir}/{data}"))?,
            marks: files.create(&format!("{dir}/{marks}"))?,
            directory: def.id.to_le_bytes().to_vec(),
            meta: IndexMeta {
                id: def.id,
                bytes: 0,
                raw_bytes: 0,
                marks_bytes: 0,
                invalid: Vec::new(),
                projection_rows: 0,
                projection_input_rows: 0,
                separated_granules: 0,
                projection_version: 0,
                default_revision: None,
            },
            granule: 0,
            previous_bounds: None,
            pages: 0,
        })
    }

    pub fn push(&mut self, row: &[Value], address: u64) -> Result<()> {
        self.meta.projection_input_rows += 1;
        self.scratch.clear();
        self.scratch
            .extend(self.def.keys.iter().map(|&p| row[p].clone()));
        if self.def.aggregates.is_empty() {
            self.scratch.push(Value::UInt64(address));
            self.records.push(std::mem::take(&mut self.scratch));
            return Ok(());
        }
        let key_count = self.types.len();
        let slot = self.groups.get(self.scratch.as_slice()).copied();
        let mut values =
            self.def
                .aggregates
                .iter()
                .zip(&self.count_nullable)
                .map(|(agg, &nullable)| match agg.kind {
                    ProjectionAggregateKind::Count => Value::UInt64(u64::from(
                        !nullable || agg.column.is_none_or(|p| !row[p].is_null()),
                    )),
                    _ => row[agg.column.expect("aggregate has a source column")].clone(),
                });
        if let Some(slot) = slot {
            let state = &mut self.records[slot][key_count..];
            for ((agg, total), value) in self.def.aggregates.iter().zip(state).zip(&mut values) {
                match agg.kind {
                    ProjectionAggregateKind::Count | ProjectionAggregateKind::Sum => {
                        match (total, value) {
                            (Value::UInt64(sum), Value::UInt64(v)) => *sum = sum.wrapping_add(v),
                            (Value::Int64(sum), Value::Int64(v)) => *sum = sum.wrapping_add(v),
                            (Value::Float64(sum), Value::Float64(v)) => *sum += v,
                            _ => {
                                return Err(Error::internal(
                                    "unexpected projection sum input type",
                                ));
                            }
                        }
                    }
                    ProjectionAggregateKind::Min | ProjectionAggregateKind::Max => {
                        let cmp = compare_key_values(&agg.result_type, total, &value);
                        if (cmp.is_gt() && agg.kind == ProjectionAggregateKind::Min)
                            || (cmp.is_lt() && agg.kind == ProjectionAggregateKind::Max)
                        {
                            *total = value;
                        }
                    }
                }
            }
        } else {
            self.groups.insert(self.scratch.clone(), self.records.len());
            self.scratch.extend(values);
            self.records.push(std::mem::take(&mut self.scratch));
        }
        Ok(())
    }

    pub fn end_granule(&mut self) -> Result<()> {
        let mut records = std::mem::take(&mut self.records);
        if self.def.aggregates.is_empty() {
            records.sort_unstable_by(|a, b| compare_keys(&self.types, a, b));
            if let (Some(first), Some(last)) = (records.first(), records.last()) {
                if self.previous_bounds.as_ref().is_some_and(|(lo, hi)| {
                    !compare_keys(&self.types, hi, first).is_gt()
                        || !compare_keys(&self.types, lo, last).is_lt()
                }) {
                    self.meta.separated_granules += 1;
                }
                self.previous_bounds = Some((
                    first[..self.types.len()].to_vec(),
                    last[..self.types.len()].to_vec(),
                ));
            }
            for chunk in records.chunks(ORDERED_PAGE_ROWS) {
                self.write_page(chunk)?;
            }
        } else if !records.is_empty() {
            // Groups retain the first physical occurrence when the base scan and
            // projection batches meet in the executor.
            self.write_page(&records)?;
            self.groups.clear();
        }
        records.clear();
        self.records = records;
        self.granule += 1;
        Ok(())
    }

    fn write_page(&mut self, records: &[Row]) -> Result<()> {
        let mut payload = Vec::new();
        write_var_uint(self.pages, &mut payload);
        for row in records {
            if self.def.aggregates.is_empty() {
                encode_ordered_row(&self.types, row, &mut payload)?;
            } else {
                for (ty, value) in self.types.iter().zip(row) {
                    write_value(ty, value, &mut payload)?;
                }
                for (agg, value) in self.def.aggregates.iter().zip(&row[self.types.len()..]) {
                    write_value(&agg.result_type, value, &mut payload)?;
                }
            }
        }
        let mut encoded = Vec::new();
        write_block(Method::Lz4, &payload, &mut encoded)?;
        self.data.write_all_at(&encoded, self.meta.bytes)?;
        if self.meta.projection_version == 0 {
            write_var_uint(self.granule, &mut self.directory);
        }
        write_var_uint(encoded.len() as u64, &mut self.directory);
        write_var_uint(records.len() as u64, &mut self.directory);
        if self.def.aggregates.is_empty() {
            for row in [&records[0], &records[records.len() - 1]] {
                for (ty, value) in self.types.iter().zip(row) {
                    write_value(ty, value, &mut self.directory)?;
                }
            }
        }
        self.meta.projection_rows += records.len() as u64;
        self.pages += 1;
        self.meta.bytes += encoded.len() as u64;
        self.meta.raw_bytes += payload.len() as u64;
        Ok(())
    }

    pub fn finish(mut self) -> Result<(IndexMeta, [Box<dyn StoreFile>; 2])> {
        let mut encoded = Vec::new();
        write_block(Method::Lz4, &self.directory, &mut encoded)?;
        self.marks.write_all_at(&encoded, 0)?;
        self.meta.marks_bytes = encoded.len() as u64;
        Ok((self.meta, [self.data, self.marks]))
    }
}

/** Build a part-wide ordered layout only on explicit realization. */
pub(crate) struct RealizedProjection<'a> {
    pub writer: ProjectionWriter,
    files: &'a dyn FileStore,
    dir: &'a str,
    runs: Vec<String>,
    next_run: usize,
    bytes: usize,
}

impl<'a> RealizedProjection<'a> {
    pub fn new(
        files: &'a dyn FileStore,
        dir: &'a str,
        table: &TableDef,
        def: &ProjectionDef,
        part_order: bool,
    ) -> Result<Self> {
        let mut writer = ProjectionWriter::new(files, dir, table, def)?;
        if part_order && def.aggregates.is_empty() {
            writer.meta.projection_version = SORTED_PART_VERSION;
        }
        Ok(Self {
            writer,
            files,
            dir,
            runs: Vec::new(),
            next_run: 0,
            bytes: 0,
        })
    }

    pub fn push(&mut self, row: &[Value], address: u64) -> Result<()> {
        self.writer.push(row, address)?;
        if self.writer.meta.projection_version != 0
            && let Some(last) = self.writer.records.last()
        {
            self.bytes = self.bytes.saturating_add(row_bytes(last));
            if self.bytes >= SORT_RUN_BYTES {
                self.flush()?;
            }
        }
        Ok(())
    }

    pub fn end_granule(&mut self) -> Result<()> {
        if self.writer.meta.projection_version == 0 {
            self.writer.end_granule()?;
        }
        Ok(())
    }

    fn create_run(&mut self) -> Result<(String, RunOutput)> {
        let path = format!(
            "{}/sort-{:032x}-{}",
            self.dir, self.writer.def.id, self.next_run
        );
        self.next_run += 1;
        let file = self.files.create(&path)?;
        Ok((path, RunOutput { file, offset: 0 }))
    }

    fn flush(&mut self) -> Result<()> {
        let (path, mut out) = self.create_run()?;
        let types = &self.writer.types;
        self.writer
            .records
            .sort_unstable_by(|a, b| record_order(types, a, b));
        let mut sink = SortPages::default();
        for row in self.writer.records.drain(..) {
            sink.push(row, &mut |page| out.page(types, page))?;
        }
        sink.finish(&mut |page| out.page(types, page))?;
        self.runs.push(path);
        self.bytes = 0;
        Ok(())
    }

    #[allow(clippy::type_complexity)]
    pub fn finish(
        mut self,
        cancel: Option<&Cancel>,
    ) -> Result<Option<(IndexMeta, [Box<dyn StoreFile>; 2])>> {
        if self.writer.meta.projection_version == 0 {
            return self.writer.finish().map(Some);
        }
        if self.runs.is_empty() {
            let mut rows = std::mem::take(&mut self.writer.records);
            rows.sort_unstable_by(|a, b| record_order(&self.writer.types, a, b));
            let mut sink = SortPages::default();
            for row in rows {
                sink.push(row, &mut |page| self.writer.write_page(page))?;
            }
            sink.finish(&mut |page| self.writer.write_page(page))?;
        } else {
            if !self.writer.records.is_empty() {
                self.flush()?;
            }
            while self.runs.len() > SORT_FAN_IN {
                let mut next = Vec::new();
                for paths in std::mem::take(&mut self.runs).chunks(SORT_FAN_IN) {
                    let (path, mut out) = self.create_run()?;
                    let types = &self.writer.types;
                    if !merge_runs(self.files, types, paths, cancel, |page| {
                        out.page(types, page)
                    })? {
                        return Ok(None);
                    }
                    next.push(path);
                }
                self.runs = next;
            }
            let types = self.writer.types.clone();
            if !merge_runs(self.files, &types, &self.runs, cancel, |page| {
                self.writer.write_page(page)
            })? {
                return Ok(None);
            }
        }
        self.writer.finish().map(Some)
    }
}

fn row_bytes(row: &[Value]) -> usize {
    size_of::<Row>() + row.iter().map(value_bytes).sum::<usize>()
}

fn record_order(types: &[DataType], a: &[Value], b: &[Value]) -> std::cmp::Ordering {
    compare_keys(types, a, b).then_with(|| a[types.len()].as_u64().cmp(&b[types.len()].as_u64()))
}

#[derive(Default)]
struct SortPages {
    rows: Vec<Row>,
    bytes: usize,
}

impl SortPages {
    fn push(&mut self, row: Row, write: &mut impl FnMut(&[Row]) -> Result<()>) -> Result<()> {
        let bytes = row_bytes(&row);
        if self.rows.len() == ORDERED_PAGE_ROWS
            || self.bytes.saturating_add(bytes) > SORT_PAGE_BYTES
        {
            self.finish(write)?;
        }
        self.rows.push(row);
        self.bytes += bytes;
        Ok(())
    }

    fn finish(&mut self, write: &mut impl FnMut(&[Row]) -> Result<()>) -> Result<()> {
        if !self.rows.is_empty() {
            write(&self.rows)?;
            self.rows.clear();
            self.bytes = 0;
        }
        Ok(())
    }
}

struct RunOutput {
    file: Box<dyn StoreFile>,
    offset: u64,
}

impl RunOutput {
    fn page(&mut self, types: &[DataType], rows: &[Row]) -> Result<()> {
        let mut data = vec![0u8; 8];
        write_var_uint(rows.len() as u64, &mut data);
        for row in rows {
            encode_ordered_row(types, row, &mut data)?;
        }
        let len = data.len() as u64 - 8;
        data[..8].copy_from_slice(&len.to_le_bytes());
        self.file.write_all_at(&data, self.offset)?;
        self.offset += data.len() as u64;
        Ok(())
    }
}

struct RunInput {
    file: Box<dyn StoreFile>,
    offset: u64,
    end: u64,
    rows: std::vec::IntoIter<Row>,
}

impl RunInput {
    fn open(files: &dyn FileStore, path: &str, types: &[DataType]) -> Result<Self> {
        let file = files.open(path)?;
        let mut input = Self {
            end: file.len()?,
            file,
            offset: 0,
            rows: Vec::new().into_iter(),
        };
        input.refill(types)?;
        Ok(input)
    }

    fn refill(&mut self, types: &[DataType]) -> Result<()> {
        if self.offset == self.end || self.rows.len() != 0 {
            return Ok(());
        }
        let mut len = [0; 8];
        self.file.read_exact_at(&mut len, self.offset)?;
        self.offset += 8;
        let len = u64::from_le_bytes(len);
        if len > self.end - self.offset {
            return Err(Error::format("invalid projection sort run page"));
        }
        let mut payload = vec![0; len as usize];
        self.file.read_exact_at(&mut payload, self.offset)?;
        self.offset += len;
        let mut data = payload.as_slice();
        let count = read_var_uint(&mut data)?;
        if !(1..=ORDERED_PAGE_ROWS as u64).contains(&count) {
            return Err(Error::format("invalid projection sort run row count"));
        }
        self.rows = (0..count)
            .map(|_| decode_ordered_row(types, &mut data))
            .collect::<Result<Vec<_>>>()?
            .into_iter();
        if !data.is_empty() {
            return Err(Error::format(
                "unexpected trailing projection sort run data",
            ));
        }
        Ok(())
    }
}

/** Merge a bounded number of runs, keeping one page per input and one output page. */
fn merge_runs(
    files: &dyn FileStore,
    types: &[DataType],
    paths: &[String],
    cancel: Option<&Cancel>,
    mut write: impl FnMut(&[Row]) -> Result<()>,
) -> Result<bool> {
    let mut readers = paths
        .iter()
        .map(|path| RunInput::open(files, path, types))
        .collect::<Result<Vec<_>>>()?;
    let mut sink = SortPages::default();
    let mut since_check = 0;
    while let Some(run) = readers
        .iter_mut()
        .filter(|r| !r.rows.as_slice().is_empty())
        .min_by(|a, b| record_order(types, &a.rows.as_slice()[0], &b.rows.as_slice()[0]))
    {
        if since_check == 0 {
            if cancel.is_some_and(Cancel::is_cancelled) {
                return Ok(false);
            }
            since_check = ORDERED_PAGE_ROWS;
        }
        since_check -= 1;
        if let Some(row) = run.rows.next() {
            sink.push(row, &mut write)?;
        }
        run.refill(types)?;
    }
    sink.finish(&mut write)?;
    if cancel.is_some_and(Cancel::is_cancelled) {
        return Ok(false);
    }
    drop(readers);
    for path in paths {
        files.remove_file(path)?;
    }
    Ok(true)
}

fn encode_ordered_row(types: &[DataType], row: &[Value], out: &mut Vec<u8>) -> Result<()> {
    for (ty, value) in types.iter().zip(row) {
        write_value(ty, value, out)?;
    }
    write_var_uint(row[types.len()].as_u64().expect("row address"), out);
    Ok(())
}

fn decode_ordered_row(types: &[DataType], input: &mut &[u8]) -> Result<Row> {
    let mut row = Vec::with_capacity(types.len() + 1);
    for ty in types {
        row.push(read_value(ty, input)?);
    }
    row.push(Value::UInt64(read_var_uint(input)?));
    Ok(row)
}

struct Page {
    ordinal: u64,
    granule: u64,
    offset: u64,
    bytes: u64,
    count: usize,
    first: Row,
    last: Row,
}

impl Page {
    fn edge(&self, descending: bool) -> &[Value] {
        if descending { &self.last } else { &self.first }
    }
}

pub(crate) struct Pages {
    def: ProjectionDef,
    keys: Vec<DataType>,
    data: Box<dyn StoreFile>,
    directory: Arc<Directory>,
    next: usize,
    metrics: Option<Arc<ScanMetrics>>,
}

pub(crate) struct Directory {
    pages: Box<[Page]>,
    monotone: bool,
    sorted_part: bool,
}

impl Directory {
    pub(crate) fn bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + std::mem::size_of_val(&*self.pages)
            + self
                .pages
                .iter()
                .flat_map(|p| [&p.first, &p.last])
                .map(|row| {
                    row.capacity().saturating_sub(row.len()) * std::mem::size_of::<Value>()
                        + row
                            .iter()
                            .map(coordinator_types::value_bytes)
                            .sum::<usize>()
                })
                .sum::<usize>()
    }

    /** Only the boundary pages of a clustered range require individual key checks. */
    fn candidates(
        &self,
        keys: &[DataType],
        ranges: &[OwnedRange],
        primary: &[Range<u64>],
        granule_limit: u64,
    ) -> Option<Vec<usize>> {
        let mut result = Vec::new();
        if self.monotone {
            for span in primary {
                let begin = self.pages.partition_point(|p| p.granule < span.start);
                let end = self.pages.partition_point(|p| p.granule < span.end);
                let window = &self.pages[begin..end];
                for range in ranges {
                    let lo = window.partition_point(|p| range.wholly_below(keys, &p.last));
                    let hi = window.partition_point(|p| !range.wholly_above(keys, &p.first));
                    if lo >= hi {
                        continue;
                    }
                    if window[hi - 1].granule - window[lo].granule + 1 > granule_limit {
                        return None;
                    }
                    result.extend(begin + lo..begin + hi);
                }
            }
            if ranges.len() > 1 {
                result.sort_unstable();
                result.dedup();
            }
        } else {
            result.extend(self.pages.iter().enumerate().filter_map(|(i, p)| {
                let pos = primary.partition_point(|r| r.end <= p.granule);
                (primary.get(pos).is_some_and(|r| r.contains(&p.granule))
                    && ranges.iter().any(|r| r.may_hold(keys, &p.first, &p.last)))
                .then_some(i)
            }));
        }
        Some(result)
    }
}

fn block(
    file: &dyn StoreFile,
    offset: u64,
    len: u64,
    metrics: Option<&ScanMetrics>,
) -> Result<Vec<u8>> {
    let mut encoded =
        vec![0; usize::try_from(len).map_err(|_| Error::format("oversized projection page"))?];
    file.read_exact_at(&mut encoded, offset)?;
    let mut out = Vec::new();
    if read_block(&encoded, &mut out)? != encoded.len() {
        return Err(Error::format("unexpected projection page boundary"));
    }
    if let Some(m) = metrics {
        m.add_bytes_compressed(encoded.len() as u64);
        m.add_bytes_uncompressed(out.len() as u64);
    }
    Ok(out)
}

impl Pages {
    fn open(
        reader: &PartReader<'_>,
        def: &ProjectionDef,
        table: &TableDef,
        record: &IndexMeta,
    ) -> Result<Self> {
        let keys = key_types(table, def);
        let directory = Self::directory(reader, def, &keys, record)?;
        Self::with_directory(reader, def, keys, record, directory)
    }

    fn directory(
        reader: &PartReader<'_>,
        def: &ProjectionDef,
        keys: &[DataType],
        record: &IndexMeta,
    ) -> Result<Arc<Directory>> {
        let load = || {
            let (files, dir) = reader.location();
            let (_, marks_name) = file_names(def.id);
            let marks = files.open(&format!("{dir}/{marks_name}"))?;
            if marks.len()? != record.marks_bytes {
                return Err(Error::format(
                    "projection directory size differs from the part record",
                ));
            }
            Self::read_directory(reader, def, keys, record, &*marks)
        };
        match reader.cache_entry() {
            Some((cache, part)) => {
                cache.projection_directory_with_metrics(part, def.id, reader.metrics(), load)
            }
            None => load().map(Arc::new),
        }
    }

    fn with_directory(
        reader: &PartReader<'_>,
        def: &ProjectionDef,
        keys: Vec<DataType>,
        record: &IndexMeta,
        directory: Arc<Directory>,
    ) -> Result<Self> {
        let (files, dir) = reader.location();
        let (data_name, _) = file_names(def.id);
        let data = files.open(&format!("{dir}/{data_name}"))?;
        if data.len()? != record.bytes {
            return Err(Error::format(
                "projection data size differs from the part record",
            ));
        }
        Ok(Self {
            def: def.clone(),
            keys,
            data,
            directory,
            next: 0,
            metrics: reader.metrics_arc(),
        })
    }

    fn read_directory(
        reader: &PartReader<'_>,
        def: &ProjectionDef,
        keys: &[DataType],
        record: &IndexMeta,
        marks: &dyn StoreFile,
    ) -> Result<Directory> {
        let directory = block(marks, 0, record.marks_bytes, reader.metrics())?;
        let sorted_part = record.projection_version == SORTED_PART_VERSION;
        if record.projection_version != 0 && (!sorted_part || !def.aggregates.is_empty()) {
            return Err(Error::format("unknown ordered projection layout"));
        }
        let mut input = directory
            .strip_prefix(&def.id.to_le_bytes()[..])
            .ok_or_else(|| Error::format("unexpected projection generation"))?;
        let mut pages = Vec::new();
        let mut offset: u64 = 0;
        let mut covered = 0u64;
        let mut last_granule = None;
        while !input.is_empty() {
            let granule = if sorted_part {
                0
            } else {
                read_var_uint(&mut input)?
            };
            let bytes = read_var_uint(&mut input)?;
            let count = read_var_uint(&mut input)?;
            if granule >= reader.meta().granules
                || bytes == 0
                || count == 0
                || count
                    > if sorted_part {
                        ORDERED_PAGE_ROWS as u64
                    } else {
                        reader.granule_rows(granule) as u64
                    }
                || granule < last_granule.unwrap_or(0)
            {
                return Err(Error::format("invalid projection directory"));
            }
            let mut fence = || {
                keys.iter()
                    .map(|ty| read_value(ty, &mut input))
                    .collect::<Result<Row>>()
            };
            let (first, last) = if def.aggregates.is_empty() {
                (fence()?, fence()?)
            } else {
                if last_granule == Some(granule) {
                    return Err(Error::format("aggregate projection repeats a granule"));
                }
                (Vec::new(), Vec::new())
            };
            covered = covered
                .checked_add(count)
                .ok_or_else(|| Error::format("oversized projection row count"))?;
            pages.push(Page {
                ordinal: pages.len() as u64,
                granule,
                offset,
                bytes,
                count: count as usize,
                first,
                last,
            });
            offset = offset
                .checked_add(bytes)
                .ok_or_else(|| Error::format("oversized projection directory"))?;
            last_granule = Some(granule);
        }
        if offset != record.bytes || covered != record.projection_rows {
            return Err(Error::format("incomplete projection directory"));
        }
        let monotone = def.aggregates.is_empty()
            && pages
                .windows(2)
                .all(|w| !compare_keys(keys, &w[0].last, &w[1].first).is_gt());
        if sorted_part && !monotone {
            return Err(Error::format("unordered part projection directory"));
        }
        Ok(Directory {
            pages: pages.into(),
            monotone,
            sorted_part,
        })
    }

    fn decode(&self, page: &Page) -> Result<Vec<Row>> {
        let bytes = block(
            &*self.data,
            page.offset,
            page.bytes,
            self.metrics.as_deref(),
        )?;
        let mut input = bytes.as_slice();
        if read_var_uint(&mut input)? != page.ordinal {
            return Err(Error::format("unexpected projection page number"));
        }
        let mut rows = Vec::with_capacity(page.count);
        for _ in 0..page.count {
            if self.def.aggregates.is_empty() {
                rows.push(decode_ordered_row(&self.keys, &mut input)?);
                continue;
            }
            let mut row: Row = self
                .keys
                .iter()
                .map(|ty| read_value(ty, &mut input))
                .collect::<Result<_>>()?;
            for agg in &self.def.aggregates {
                row.push(read_value(&agg.result_type, &mut input)?);
            }
            rows.push(row);
        }
        if !input.is_empty() {
            return Err(Error::format("unexpected trailing projection data"));
        }
        Ok(rows)
    }

    pub(crate) fn id(&self) -> u128 {
        self.def.id
    }

    /** A failed page returns its base granule, allowing lossless fallback after earlier pages. */
    #[allow(clippy::type_complexity)]
    pub fn next_groups(&mut self) -> Option<(u64, Option<(u128, Vec<Row>)>)> {
        let page = self.directory.pages.get(self.next)?;
        self.next += 1;
        Some((
            page.granule,
            self.decode(page).ok().map(|rows| (self.def.id, rows)),
        ))
    }
}

fn eligible<'a>(
    meta: &'a PartMeta,
    table: &TableDef,
    def: &ProjectionDef,
) -> Option<&'a IndexMeta> {
    if inputs(def).any(|p| {
        meta.find_column(&table.columns[p].name, p).is_none_or(|i| {
            let col = &meta.columns[i];
            col.expired || col.ty != table.columns[p].data_type
        })
    }) {
        return None;
    }
    meta.indexes.iter().find(|r| {
        r.id == def.id
            && r.invalid.is_empty()
            && r.projection_input_rows == meta.rows - meta.deleted
            && r.default_revision
                .is_none_or(|v| v == table.storage.metadata_revision)
    })
}

fn base_bytes(meta: &PartMeta, table: &TableDef, columns: &[usize]) -> u64 {
    columns
        .iter()
        .filter_map(|&p| meta.find_column(&table.columns[p].name, p))
        .map(|i| {
            meta.columns[i].streams.iter().map(|s| s.bytes).sum::<u64>()
                + meta.columns[i].marks_bytes
        })
        .sum()
}

/** Use the granule-local projection directory as a conservative bound for an OR arm. */
pub(crate) fn prune_granules(
    reader: &PartReader<'_>,
    table: &TableDef,
    id: u128,
    ranges: &[LiteralKeyRange],
    selected: &mut Vec<u64>,
) -> bool {
    let meta = reader.meta();
    let Some(def) = table
        .projections()
        .iter()
        .find(|def| def.id == id && def.aggregates.is_empty())
    else {
        return false;
    };
    let Some(record) = eligible(meta, table, def) else {
        return false;
    };
    // Part-wide layouts do not map directory pages to base granules.
    if record.projection_version != 0 || record.marks_bytes >= base_bytes(meta, table, &def.keys) {
        return false;
    }
    let keys = key_types(table, def);
    let Ok(directory) = Pages::directory(reader, def, &keys, record) else {
        return false;
    };
    let ranges: Vec<_> = ranges
        .iter()
        .map(|r| OwnedRange::of(&r.borrowed(), keys.len()))
        .collect();
    selected.retain(|&granule| {
        let start = directory
            .pages
            .partition_point(|page| page.granule < granule);
        directory.pages[start..]
            .iter()
            .take_while(|page| page.granule == granule)
            .any(|page| {
                ranges
                    .iter()
                    .any(|r| r.may_hold(&keys, &page.first, &page.last))
            })
    });
    true
}

pub(crate) fn group_candidate<'a>(
    meta: &'a PartMeta,
    table: &'a TableDef,
    ids: &[u128],
    columns: &[usize],
    selected_granules: u64,
) -> Option<(&'a ProjectionDef, &'a IndexMeta)> {
    let estimate = |full: u64| full.saturating_mul(selected_granules) / meta.granules.max(1);
    let base = estimate(base_bytes(meta, table, columns));
    let rows = estimate(meta.rows - meta.deleted);
    table
        .projections()
        .iter()
        .filter(|p| !p.aggregates.is_empty() && ids.contains(&p.id))
        .filter_map(|p| eligible(meta, table, p).map(|r| (p, r)))
        .filter(|(_, r)| {
            r.projection_rows > 0 && r.projection_rows < rows / 2 && r.bytes + r.marks_bytes < base
        })
        .min_by_key(|(_, r)| r.bytes + r.marks_bytes)
}

pub(crate) fn groups(
    reader: &PartReader<'_>,
    table: &TableDef,
    ids: &[u128],
    columns: &[usize],
    selected_granules: u64,
) -> Option<Pages> {
    let meta = reader.meta();
    let (def, record) = group_candidate(meta, table, ids, columns, selected_granules)?;
    Pages::open(reader, def, table, record).ok()
}

struct AddressProbe<'a> {
    def: &'a ProjectionDef,
    record: &'a IndexMeta,
    directory: Arc<Directory>,
    keys: Vec<DataType>,
    ranges: Vec<OwnedRange>,
    pages: Vec<usize>,
    complete: Vec<Range<u64>>,
    page_bytes: u64,
}

impl AddressProbe<'_> {
    fn matching_rows(
        self,
        reader: &PartReader<'_>,
        keep: impl Fn(u64) -> bool,
    ) -> Option<RoaringTreemap> {
        let meta = reader.meta();
        let layout = meta.layout();
        let mut rows = RoaringTreemap::new();
        for span in self.complete {
            rows.insert_range(span);
        }
        if self.pages.is_empty() {
            return Some(rows);
        }
        let data =
            Pages::with_directory(reader, self.def, self.keys, self.record, self.directory).ok()?;
        for i in self.pages {
            let page = &data.directory.pages[i];
            for record in data.decode(page).ok()? {
                let address = record.last()?.as_u64()?;
                if address >= meta.rows
                    || (!data.directory.sorted_part && layout.granule(address) != page.granule)
                {
                    return None;
                }
                if keep(address)
                    && self
                        .ranges
                        .iter()
                        .any(|r| r.may_hold(&data.keys, &record, &record))
                {
                    rows.insert(address);
                }
            }
        }
        Some(rows)
    }
}

/** When directory bounds cover every physical row in a granule, use its address span. */
fn complete_granules(
    meta: &PartMeta,
    directory: &Directory,
    keys: &[DataType],
    ranges: &[OwnedRange],
    pages: Vec<usize>,
) -> (Vec<Range<u64>>, Vec<usize>) {
    if directory.sorted_part || pages.is_empty() {
        return (Vec::new(), pages);
    }
    let layout = meta.layout();
    let mut complete = Vec::new();
    let mut partial = Vec::new();
    for indices in pages.chunk_by(|&a, &b| directory.pages[a].granule == directory.pages[b].granule)
    {
        let granule = directory.pages[indices[0]].granule;
        let count = indices
            .iter()
            .map(|&i| directory.pages[i].count)
            .sum::<usize>();
        if count == layout.rows(granule)
            && indices.iter().all(|&i| {
                let page = &directory.pages[i];
                ranges.iter().any(|r| {
                    !r.wholly_below(keys, &page.first) && !r.wholly_above(keys, &page.last)
                })
            })
        {
            complete.push(layout.first(granule)..layout.first(granule + 1));
        } else {
            partial.extend_from_slice(indices);
        }
    }
    (complete, partial)
}

/** Compare matching page costs before reading the best projection's address stream. */
pub(crate) fn addresses(
    reader: &PartReader<'_>,
    table: &TableDef,
    columns: &[usize],
    requests: &[ProjectionRange<'_>],
    primary: &[Range<u64>],
) -> Option<(u128, RoaringTreemap)> {
    let meta = reader.meta();
    let full = base_bytes(meta, table, columns);
    let granules: u64 = primary.iter().map(|r| r.end - r.start).sum();
    let rows_in_primary: u64 = primary
        .iter()
        .map(|r| {
            let layout = meta.layout();
            layout.first(r.end) - layout.first(r.start)
        })
        .sum();
    let in_granules = |bytes: u64, count: u64| bytes.saturating_mul(count) / meta.granules.max(1);
    let mut chosen = None;
    let mut best = u64::MAX;
    for request in requests {
        let Some(def) = table
            .projections()
            .iter()
            .find(|p| p.id == request.id && p.aggregates.is_empty())
        else {
            continue;
        };
        let Some(record) = eligible(meta, table, def) else {
            continue;
        };
        if request.ranges.is_empty() || granules == 0 {
            continue;
        }
        let clustered = record.projection_version == 0
            && record.separated_granules.saturating_mul(4)
                >= meta.granules.saturating_sub(1).saturating_mul(3);
        let sorted = record.projection_version == SORTED_PART_VERSION;
        if !clustered && !sorted {
            continue;
        }
        let prefix = request
            .ranges
            .iter()
            .flat_map(|r| [r.low, r.high])
            .flatten()
            .map(|bound| bound.values.len())
            .max()
            .unwrap_or(0)
            .min(def.keys.len());
        let filter = base_bytes(meta, table, &def.keys[..prefix]);
        let filter_scan = in_granules(filter, granules);
        let budget = if sorted { filter_scan } else { filter_scan / 4 };
        if record.marks_bytes >= budget || record.marks_bytes >= best {
            continue;
        }
        let keys = key_types(table, def);
        let Ok(directory) = Pages::directory(reader, def, &keys, record) else {
            continue;
        };
        let ranges: Vec<_> = request
            .ranges
            .iter()
            .map(|r| OwnedRange::of(r, keys.len()))
            .collect();
        let pages = if sorted {
            sorted_candidate_pages(&directory, &keys, &ranges)
        } else {
            let Some(pages) = directory.candidates(&keys, &ranges, primary, granules / 4) else {
                continue;
            };
            pages
        };
        let mut matches = 0u64;
        let mut touched = 0u64;
        let mut previous = None;
        for &i in &pages {
            let page = &directory.pages[i];
            matches = matches.saturating_add(page.count as u64);
            if previous != Some(page.granule) {
                touched += 1;
                previous = Some(page.granule);
            }
        }
        if !sorted
            && (touched.saturating_mul(4) > granules || matches >= rows_in_primary.div_ceil(2))
        {
            continue;
        }
        if sorted {
            // Directory pages bound the number of matching rows, but their base
            // addresses are unknown until the winning projection is decoded.
            touched = matches.min(granules);
        }
        let (complete, pages) = complete_granules(meta, &directory, &keys, &ranges, pages);
        let page_bytes = pages.iter().fold(record.marks_bytes, |sum, &i| {
            sum.saturating_add(directory.pages[i].bytes)
        });
        let estimated = page_bytes.saturating_add(in_granules(full, touched));
        if page_bytes < budget && estimated < best && (sorted || estimated < filter_scan) {
            best = estimated;
            chosen = Some((
                AddressProbe {
                    def,
                    record,
                    directory,
                    keys,
                    ranges,
                    pages,
                    complete,
                    page_bytes,
                },
                filter,
                sorted,
            ));
        }
    }
    let (probe, filter, sorted) = chosen?;
    let id = probe.def.id;
    let page_bytes = probe.page_bytes;
    let layout = meta.layout();
    let mut rows = probe.matching_rows(reader, |address| {
        let granule = layout.granule(address);
        let span = primary.partition_point(|range| range.end <= granule);
        primary.get(span).is_some_and(|r| r.contains(&granule))
    })?;
    let touched = touched_granules(&rows, layout);
    let projected = page_bytes.saturating_add(in_granules(full, touched));
    let ordinary = if sorted {
        in_granules(filter, granules)
            .saturating_add(in_granules(full.saturating_sub(filter), touched))
    } else {
        in_granules(full, granules)
    };
    if projected >= ordinary {
        return None;
    }
    if !rows.is_empty() && requests.len() > 1 {
        intersect_projection(reader, table, requests, id, full, &mut rows);
    }
    Some((id, rows))
}

/** Use at most one additional layout, based on a bound on base granules it can retain. */
fn intersect_projection(
    reader: &PartReader<'_>,
    table: &TableDef,
    requests: &[ProjectionRange<'_>],
    first: u128,
    base_bytes: u64,
    rows: &mut RoaringTreemap,
) {
    let meta = reader.meta();
    let touched = super::super::scan::row_granule_ranges(rows, meta.layout());
    let granules: u64 = touched.iter().map(|r| r.end - r.start).sum();
    let read = |count: u64| base_bytes.saturating_mul(count) / meta.granules.max(1);
    let mut best = None;
    let mut saving = 0;
    for request in requests
        .iter()
        .filter(|r| r.id != first && !r.ranges.is_empty())
    {
        let Some(def) = table
            .projections()
            .iter()
            .find(|p| p.id == request.id && p.aggregates.is_empty())
        else {
            continue;
        };
        let Some(record) = eligible(meta, table, def) else {
            continue;
        };
        if record.marks_bytes >= read(granules) {
            continue;
        }
        let keys = key_types(table, def);
        let Ok(directory) = Pages::directory(reader, def, &keys, record) else {
            continue;
        };
        let ranges: Vec<_> = request
            .ranges
            .iter()
            .map(|r| OwnedRange::of(r, keys.len()))
            .collect();
        let pages = if directory.sorted_part {
            sorted_candidate_pages(&directory, &keys, &ranges)
        } else {
            let Some(pages) = directory.candidates(&keys, &ranges, &touched, granules) else {
                continue;
            };
            pages
        };
        let mut bound = 0u64;
        let mut previous = None;
        for &i in &pages {
            let page = &directory.pages[i];
            if directory.sorted_part {
                bound = bound.saturating_add(page.count as u64);
            } else if previous != Some(page.granule) {
                bound += 1;
                previous = Some(page.granule);
            }
        }
        let (complete, pages) = complete_granules(meta, &directory, &keys, &ranges, pages);
        let cost = pages.iter().fold(record.marks_bytes, |sum, &i| {
            sum.saturating_add(directory.pages[i].bytes)
        });
        let next = read(granules.saturating_sub(bound)).saturating_sub(cost);
        if next > saving {
            saving = next;
            best = Some(AddressProbe {
                def,
                record,
                directory,
                keys,
                ranges,
                pages,
                complete,
                page_bytes: cost,
            });
        }
    }
    if let Some(probe) = best
        && let Some(mut matching) = probe.matching_rows(reader, |address| rows.contains(address))
    {
        matching &= &*rows;
        *rows = matching;
    }
}

fn sorted_candidate_pages(
    directory: &Directory,
    keys: &[DataType],
    ranges: &[OwnedRange],
) -> Vec<usize> {
    let mut pages = Vec::new();
    for range in ranges {
        let lo = directory
            .pages
            .partition_point(|page| range.wholly_below(keys, &page.last));
        let hi = directory
            .pages
            .partition_point(|page| !range.wholly_above(keys, &page.first));
        pages.extend(lo..hi);
    }
    if ranges.len() > 1 {
        pages.sort_unstable();
        pages.dedup();
    }
    pages
}

/** Select at most `limit` physical addresses with the best requested key prefix.
 * Pages are visited in order of their best possible key. The lower physical address
 * wins when keys compare equal, including descending scans and a repeated prefix.
 * Any unreadable page abandons this choice before the caller publishes candidates. */
pub(crate) fn ranked_addresses(
    reader: &PartReader<'_>,
    table: &TableDef,
    keys: &[usize],
    desc: bool,
    granules: Range<u64>,
    limit: usize,
) -> Option<(u128, RoaringTreemap)> {
    let meta = reader.meta();
    if keys.is_empty() || limit == 0 || limit as u64 >= (meta.rows - meta.deleted).div_ceil(8) {
        return None;
    }
    let columns = base_bytes(meta, table, keys);
    let base = columns.saturating_mul(granules.end - granules.start) / meta.granules.max(1);
    let (def, record) = table
        .projections()
        .iter()
        .filter(|p| p.aggregates.is_empty() && p.keys.starts_with(keys))
        .filter_map(|p| eligible(meta, table, p).map(|r| (p, r)))
        .filter(|(_, r)| r.marks_bytes < base)
        .min_by_key(|(_, r)| r.marks_bytes + r.bytes / r.projection_input_rows.max(1))?;
    let data = Pages::open(reader, def, table, record).ok()?;
    let types = &data.keys[..keys.len()];
    let compare = |a: &[Value], b: &[Value]| {
        let result = compare_keys(types, a, b);
        if desc { result.reverse() } else { result }
    };
    let mut pages: Vec<_> = data
        .directory
        .pages
        .iter()
        .filter(|p| data.directory.sorted_part || granules.contains(&p.granule))
        .collect();
    if data.directory.sorted_part {
        if desc {
            pages.reverse();
        }
    } else {
        pages.sort_unstable_by(|a, b| {
            compare(a.edge(desc), b.edge(desc)).then(a.granule.cmp(&b.granule))
        });
    }
    let mut selected: Vec<(Row, u64)> = Vec::new();
    let mut cost = record.marks_bytes;
    for page in pages {
        if selected.len() == limit {
            let (worst, address) = selected.last()?;
            if !compare(page.edge(desc), worst)
                .then((meta.layout().first(page.granule)).cmp(address))
                .is_lt()
            {
                break;
            }
        }
        cost += page.bytes;
        if cost >= base {
            return None;
        }
        for mut row in data.decode(page).ok()? {
            let address = row.pop()?.as_u64()?;
            if address >= meta.rows
                || (!data.directory.sorted_part && meta.layout().granule(address) != page.granule)
            {
                return None;
            }
            if granules.contains(&(meta.layout().granule(address))) {
                selected.push((row, address));
            }
        }
        let order = |a: &(Row, u64), b: &(Row, u64)| compare(&a.0, &b.0).then(a.1.cmp(&b.1));
        if selected.len() > limit {
            selected.select_nth_unstable_by(limit, order);
            selected.truncate(limit);
        }
        // Keep the worst retained key available for the next directory fence.
        if selected.len() == limit {
            let worst = (0..limit).max_by(|&a, &b| order(&selected[a], &selected[b]))?;
            selected.swap(worst, limit - 1);
        }
    }
    let rows: RoaringTreemap = selected.into_iter().map(|(_, address)| address).collect();
    let touched = touched_granules(&rows, meta.layout());
    (cost + columns.saturating_mul(touched) / meta.granules.max(1) < base).then_some((def.id, rows))
}

fn touched_granules(rows: &RoaringTreemap, layout: super::meta::GranuleMap<'_>) -> u64 {
    let mut count = 0;
    let mut addresses = rows.iter();
    while let Some(row) = addresses.next() {
        count += 1;
        addresses.advance_to(layout.first(layout.granule(row) + 1));
    }
    count
}
