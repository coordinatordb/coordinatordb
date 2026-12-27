/*!
 * [`BlocksCursor`]: the rows of one version of a `MemoryStore` table, block after block, less
 * the rows the version removed (see the [crate documentation](crate#reads)), and
 * [`BlockMorsels`], that scan split into morsels for threads to read at once.
 */

use std::sync::Arc;

use coordinator_columns::{
    Block as ColumnBlock, BlockSchema as ColumnBlockSchema, Column, RowSelection,
};
use coordinator_storage::{RowLocator, RuntimeFilterBinding, ScanCursor, ScanMetrics, ScanMorsels};
use coordinator_types::{DataType, Error, Result, Row, Value};

use crate::block::BlockRef;
use crate::columns::{BlockLayout, ColumnSource, ReadColumn};
use crate::version::Version;

/**
 * A place in the rows of a version: a chunk of its block list, a block's index in the
 * chunk, and a row's number in the block. Places order as the scan meets them.
 */
type Place = (usize, usize, u64);

/** The place past every row: where a scan of the whole version ends. */
const END: Place = (usize::MAX, 0, 0);

/**
 * A scan of one version, or of the rows from one place of it to another: it holds the
 * version, so a statement that replaces it or later appends rows
 * changes nothing the scan returns.
 */
pub struct BlocksCursor {
    version: Arc<Version>,
    /** The chunk of the block list the next row is in. */
    chunk: usize,
    /** The block's index in the chunk. */
    index: usize,
    /** The next row's number in the block. */
    row: u64,
    /** Where the scan stops: the first place it does not read. */
    end: Place,
    /** The stored columns read. */
    read: Arc<[ReadColumn]>,
    /** Where the blocks of the last block's schema give them: blocks share a schema. */
    layout: Option<BlockLayout>,
    /** Conservative join runtime filters evaluated directly on key columns before slicing payload. */
    runtime_filters: Arc<[RuntimeFilterBinding]>,
    /** Stored column descriptors for `runtime_filters` (aligned 1-to-1 by position). */
    filter_read: Arc<[ReadColumn]>,
    /** Cached block layout for `filter_read`. */
    filter_layout: Option<BlockLayout>,
    /** The number of the table's columns, the width of a row. */
    width: usize,
    /** Whether to append a hidden `UInt128` [`RowLocator`] column at index `width`. */
    include_row_locator: bool,
    /** Whether the scan request carried a `PREWHERE` predicate. */
    has_prewhere: bool,
    /** Optional shared scan telemetry populated only when profiling is enabled. */
    metrics: Option<Arc<ScanMetrics>>,
}

/** Approximate uncompressed bytes for physical slice `start..stop` of `block`. */
#[inline]
fn slice_uncompressed_bytes(block: &BlockRef, start: u64, stop: u64) -> u64 {
    if start == 0 && stop == block.block.rows {
        block.block.bytes
    } else if block.block.rows > 0 && stop > start {
        ((u128::from(block.block.bytes) * u128::from(stop - start)) / u128::from(block.block.rows))
            as u64
    } else {
        0
    }
}

impl BlocksCursor {
    /**
     * A scan of `version` returning rows of `width` columns, of which those of `read` are
     * read and the others are NULL.
     */
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        version: Arc<Version>,
        read: Arc<[ReadColumn]>,
        width: usize,
        include_row_locator: bool,
        runtime_filters: Arc<[RuntimeFilterBinding]>,
        filter_read: Arc<[ReadColumn]>,
        has_prewhere: bool,
        metrics: Option<Arc<ScanMetrics>>,
    ) -> BlocksCursor {
        BlocksCursor::between(
            version,
            read,
            width,
            (0, 0, 0),
            END,
            include_row_locator,
            runtime_filters,
            filter_read,
            has_prewhere,
            metrics,
        )
    }

    /** A scan of the rows of `version` from place `start` up to `end`, as [`BlocksCursor::new`] reads them. */
    #[allow(clippy::too_many_arguments)]
    fn between(
        version: Arc<Version>,
        read: Arc<[ReadColumn]>,
        width: usize,
        start: Place,
        end: Place,
        include_row_locator: bool,
        runtime_filters: Arc<[RuntimeFilterBinding]>,
        filter_read: Arc<[ReadColumn]>,
        has_prewhere: bool,
        metrics: Option<Arc<ScanMetrics>>,
    ) -> BlocksCursor {
        let (chunk, index, row) = start;
        BlocksCursor {
            version,
            chunk,
            index,
            row,
            end,
            read,
            layout: None,
            runtime_filters,
            filter_read,
            filter_layout: None,
            width,
            include_row_locator,
            has_prewhere,
            metrics,
        }
    }

    /** Count remaining unstarted blocks in this cursor's `[current, end)` range. */
    fn remaining_start_blocks(&self) -> u64 {
        if self.at_end() {
            return 0;
        }
        let mut count = 0u64;
        let mut chunk_idx = self.chunk;
        let mut block_idx = self.index;
        let mut row = self.row;
        while let Some(chunk) = self.version.blocks.chunk(chunk_idx) {
            if (chunk_idx, block_idx, row) >= self.end {
                break;
            }
            if block_idx >= chunk.len() {
                chunk_idx += 1;
                block_idx = 0;
                row = 0;
                continue;
            }
            if row == 0 {
                count += 1;
            }
            block_idx += 1;
            row = 0;
        }
        count
    }

    /** Whether the scan is at its end place. */
    fn at_end(&self) -> bool {
        (self.chunk, self.index, self.row) >= self.end
    }

    /** Whether any attached runtime filter is already Ready with zero keys. */
    fn has_empty_runtime_filter(&self) -> bool {
        self.runtime_filters
            .iter()
            .any(|rf| rf.filter.data().is_some_and(|d| d.is_empty()))
    }

    /** Whether any attached runtime filter is Pending or Ready. */
    fn has_active_runtime_filters(&self) -> bool {
        self.runtime_filters
            .iter()
            .any(|rf| !rf.filter.is_bypassed())
    }

    /** Narrow `selection` over `block` using all Ready runtime filters without touching payload columns. */
    fn apply_runtime_filters(
        &mut self,
        block: &BlockRef,
        mut selection: RowSelection,
    ) -> Result<RowSelection> {
        if self.runtime_filters.is_empty() {
            return Ok(selection);
        }
        let block_rows = block.block.rows as usize;
        if selection.len(block_rows) == 0 {
            return Ok(selection);
        }
        if !self
            .filter_layout
            .as_ref()
            .is_some_and(|layout| Arc::ptr_eq(&layout.schema, &block.block.schema))
        {
            self.filter_layout = Some(BlockLayout::of(&block.block.schema, &self.filter_read)?);
        }
        let filter_layout = self.filter_layout.as_ref().expect("set above");
        for rf in self.runtime_filters.iter() {
            let Some(data) = rf.filter.data() else {
                continue;
            };
            if data.is_empty() {
                return Ok(RowSelection::range(0..0));
            }
            let Some(pos) = self
                .filter_read
                .iter()
                .position(|c| c.position == rf.column)
            else {
                continue;
            };
            match &filter_layout.sources[pos] {
                ColumnSource::Stored { index, cast: None } => {
                    selection = data.filter_buffer(&block.block.columns[*index], selection);
                }
                ColumnSource::Stored {
                    index,
                    cast: Some(cast),
                } => {
                    let source = &block.block.columns[*index];
                    let len = selection.len(block_rows);
                    let mut kept = Vec::with_capacity(len.min(1024));
                    for i in 0..len {
                        let phys = selection.source_row(i);
                        let val = cast.cast(source.value(phys)?)?;
                        if data.may_contain_value(&val) {
                            kept.push(phys as u32);
                        }
                    }
                    selection = if kept.len() == len {
                        selection
                    } else if kept.is_empty() {
                        RowSelection::range(0..0)
                    } else {
                        RowSelection::indices(kept)
                    };
                }
                ColumnSource::Missing(val) => {
                    if !data.may_contain_value(val) {
                        return Ok(RowSelection::range(0..0));
                    }
                }
            }
            if selection.len(block_rows) == 0 {
                break;
            }
        }
        Ok(selection)
    }

    /** Check whether a single physical `row` in `block` survives all Ready runtime filters. */
    fn row_matches_runtime_filters(&mut self, block: &BlockRef, row: usize) -> Result<bool> {
        if self.runtime_filters.is_empty() {
            return Ok(true);
        }
        if !self
            .filter_layout
            .as_ref()
            .is_some_and(|layout| Arc::ptr_eq(&layout.schema, &block.block.schema))
        {
            self.filter_layout = Some(BlockLayout::of(&block.block.schema, &self.filter_read)?);
        }
        let filter_layout = self.filter_layout.as_ref().expect("set above");
        for rf in self.runtime_filters.iter() {
            let Some(data) = rf.filter.data() else {
                continue;
            };
            if data.is_empty() {
                return Ok(false);
            }
            let Some(pos) = self
                .filter_read
                .iter()
                .position(|c| c.position == rf.column)
            else {
                continue;
            };
            let val = filter_layout.sources[pos].value(&block.block.columns, row)?;
            if !data.may_contain_value(&val) {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

impl ScanCursor for BlocksCursor {
    /**
     * The next row in place, its columns read from the block's buffers by name.
     *
     * # Errors
     *
     * `FORMAT_ERROR` from a buffer's value, which a value pushed by its type never meets; the
     * errors of converting a value to the type `ALTER TABLE` gave its column.
     */
    fn next_row(&mut self) -> Result<Option<Row>> {
        if self.has_empty_runtime_filter() {
            if let Some(m) = &self.metrics {
                let pruned = self.remaining_start_blocks();
                if pruned > 0 {
                    m.add_parts_pruned_runtime_filter(pruned);
                }
            }
            self.chunk = usize::MAX;
            return Ok(None);
        }
        loop {
            if self.at_end() {
                return Ok(None);
            }
            let Some(chunk) = self.version.blocks.chunk(self.chunk) else {
                return Ok(None);
            };
            let Some(block) = chunk.get(self.index).cloned() else {
                self.chunk += 1;
                self.index = 0;
                continue;
            };
            if self.row >= block.block.rows {
                self.index += 1;
                self.row = 0;
                continue;
            }
            let row = self.row;
            self.row += 1;
            if let Some(m) = &self.metrics
                && row == 0
            {
                m.add_parts_read(1);
                m.add_bytes_uncompressed(block.block.bytes);
            }
            if block.is_removed(row) {
                continue;
            }
            if let Some(m) = &self.metrics {
                m.add_rows_scanned(1);
                if self.has_prewhere {
                    m.add_rows_after_prewhere(1);
                }
            }
            if !self.runtime_filters.is_empty()
                && !self.row_matches_runtime_filters(&block, row as usize)?
            {
                if let Some(m) = &self.metrics {
                    m.add_rows_pruned_runtime_filter(1);
                }
                continue;
            }
            if !self
                .layout
                .as_ref()
                .is_some_and(|layout| Arc::ptr_eq(&layout.schema, &block.block.schema))
            {
                self.layout = Some(BlockLayout::of(&block.block.schema, &self.read)?);
            }
            let layout = self.layout.as_ref().expect("set above");
            let total_width = self.width + usize::from(self.include_row_locator);
            let mut out = vec![Value::Null; total_width];
            for (column, source) in self.read.iter().zip(&layout.sources) {
                out[column.position] = source.value(&block.block.columns, row as usize)?;
            }
            if self.include_row_locator {
                out[self.width] = Value::from_u128(RowLocator::new(block.id(), row).to_u128());
            }
            return Ok(Some(out));
        }
    }

    /** Return existing immutable columns with a deletion/range/runtime-filter selection. */
    fn next_block(&mut self, schema: &Arc<ColumnBlockSchema>) -> Result<Option<ColumnBlock>> {
        if self.has_empty_runtime_filter() {
            if let Some(m) = &self.metrics {
                let pruned = self.remaining_start_blocks();
                if pruned > 0 {
                    m.add_parts_pruned_runtime_filter(pruned);
                }
            }
            self.chunk = usize::MAX;
            return Ok(None);
        }
        loop {
            if self.at_end() {
                return Ok(None);
            }
            let Some(chunk) = self.version.blocks.chunk(self.chunk) else {
                return Ok(None);
            };
            let Some(block) = chunk.get(self.index).cloned() else {
                self.chunk += 1;
                self.index = 0;
                continue;
            };
            if self.row >= block.block.rows {
                self.index += 1;
                self.row = 0;
                continue;
            }
            let mut stop = (self.row + 65_536).min(block.block.rows);
            if (self.chunk, self.index) == (self.end.0, self.end.1) {
                stop = stop.min(self.end.2);
            }
            let start = self.row;
            self.row = stop;
            let selection = if let Some(removed) = &block.removed {
                let indices = (start..stop)
                    .filter(|row| !removed.contains(*row))
                    .map(|row| row as u32)
                    .collect::<Vec<_>>();
                RowSelection::indices(indices)
            } else {
                RowSelection::range(start as u32..stop as u32)
            };
            let live_rows = selection.len(block.block.rows as usize) as u64;
            let selection = self.apply_runtime_filters(&block, selection)?;
            let rows = selection.len(block.block.rows as usize);
            if let Some(m) = &self.metrics {
                if start == 0 {
                    m.add_parts_read(1);
                }
                m.add_bytes_uncompressed(slice_uncompressed_bytes(&block, start, stop));
                m.add_rows_scanned(live_rows);
                if self.has_prewhere {
                    m.add_rows_after_prewhere(live_rows);
                }
                let rf_pruned = live_rows.saturating_sub(rows as u64);
                if rf_pruned > 0 {
                    m.add_rows_pruned_runtime_filter(rf_pruned);
                }
            }
            if rows == 0 {
                continue;
            }
            if !self
                .layout
                .as_ref()
                .is_some_and(|layout| Arc::ptr_eq(&layout.schema, &block.block.schema))
            {
                self.layout = Some(BlockLayout::of(&block.block.schema, &self.read)?);
            }
            let layout = self.layout.as_ref().expect("set above");
            let total_width = self.width + usize::from(self.include_row_locator);
            let mut columns = (0..total_width).map(|_| None).collect::<Vec<_>>();
            for (requested, source) in self.read.iter().zip(&layout.sources) {
                columns[requested.position] = Some(match source {
                    ColumnSource::Stored { index, cast: None } => {
                        Column::new(Arc::clone(&block.block.columns[*index]))
                            .selected(selection.clone())
                    }
                    ColumnSource::Stored {
                        index,
                        cast: Some(cast),
                    } => {
                        let source = &block.block.columns[*index];
                        let mut buffer = coordinator_columns::ColumnBuffer::new(&requested.ty);
                        for row in 0..rows {
                            let source_row = selection.source_row(row);
                            buffer.push(cast.cast(source.value(source_row)?)?)?;
                        }
                        Column::new(Arc::new(buffer))
                    }
                    ColumnSource::Missing(value) => {
                        Column::constant(requested.ty.clone(), value.clone(), rows)
                    }
                });
            }
            if self.include_row_locator {
                let block_id = block.id();
                let mut loc_buf = coordinator_columns::ColumnBuffer::new(&DataType::UInt128);
                loc_buf.reserve(rows);
                for row in 0..rows {
                    let source_row = selection.source_row(row) as u64;
                    loc_buf.push(Value::from_u128(
                        RowLocator::new(block_id, source_row).to_u128(),
                    ))?;
                }
                columns[self.width] = Some(Column::new(Arc::new(loc_buf)));
            }
            return Ok(Some(ColumnBlock::new(Arc::clone(schema), columns, rows)?));
        }
    }

    /** The rows in place still to come, counted without slicing payload columns. */
    fn count(&mut self) -> Result<u64> {
        if self.has_active_runtime_filters() {
            if self.has_empty_runtime_filter() {
                if let Some(m) = &self.metrics {
                    let pruned = self.remaining_start_blocks();
                    if pruned > 0 {
                        m.add_parts_pruned_runtime_filter(pruned);
                    }
                }
                self.chunk = usize::MAX;
                return Ok(0);
            }
            let mut n = 0u64;
            while !self.at_end() {
                let Some(chunk) = self.version.blocks.chunk(self.chunk) else {
                    break;
                };
                let Some(block) = chunk.get(self.index).cloned() else {
                    self.chunk += 1;
                    self.index = 0;
                    continue;
                };
                let stop = if (self.chunk, self.index) == (self.end.0, self.end.1) {
                    self.end.2.min(block.block.rows)
                } else {
                    block.block.rows
                };
                if self.row < stop {
                    let start = self.row;
                    let selection = if let Some(removed) = &block.removed {
                        let indices = (start..stop)
                            .filter(|row| !removed.contains(*row))
                            .map(|row| row as u32)
                            .collect::<Vec<_>>();
                        RowSelection::indices(indices)
                    } else {
                        RowSelection::range(start as u32..stop as u32)
                    };
                    let live_rows = selection.len(block.block.rows as usize) as u64;
                    let filtered = self.apply_runtime_filters(&block, selection)?;
                    let kept = filtered.len(block.block.rows as usize) as u64;
                    if let Some(m) = &self.metrics {
                        if start == 0 {
                            m.add_parts_read(1);
                        }
                        m.add_bytes_uncompressed(slice_uncompressed_bytes(&block, start, stop));
                        m.add_rows_scanned(live_rows);
                        if self.has_prewhere {
                            m.add_rows_after_prewhere(live_rows);
                        }
                        let rf_pruned = live_rows.saturating_sub(kept);
                        if rf_pruned > 0 {
                            m.add_rows_pruned_runtime_filter(rf_pruned);
                        }
                    }
                    n += kept;
                }
                self.index += 1;
                self.row = 0;
            }
            self.chunk = usize::MAX;
            return Ok(n);
        }
        if (self.chunk, self.index, self.row) == (0, 0, 0) && self.end == END {
            self.chunk = usize::MAX;
            return Ok(self.version.rows);
        }
        let mut n = 0;
        while !self.at_end() {
            let Some(chunk) = self.version.blocks.chunk(self.chunk) else {
                break;
            };
            let Some(block) = chunk.get(self.index) else {
                self.chunk += 1;
                self.index = 0;
                continue;
            };
            // The rows from `row` on, up to the end place when it is in this block.
            let stop = if (self.chunk, self.index) == (self.end.0, self.end.1) {
                self.end.2.min(block.block.rows)
            } else {
                block.block.rows
            };
            if self.row < stop {
                n += block.live_from(self.row) - block.live_from(stop);
            }
            self.index += 1;
            self.row = 0;
        }
        self.chunk = usize::MAX;
        Ok(n)
    }
}

/**
 * The scan of one version split into morsels: runs of rows in block order, each of at
 * least the rows asked for (the last may hold fewer), a morsel taking rows of as many
 * blocks as it needs and a large block split between morsels. A block's rows are its
 * physical rows, removed ones included. It holds the version, as a scan does.
 */
pub struct BlockMorsels {
    version: Arc<Version>,
    read: Arc<[ReadColumn]>,
    width: usize,
    runtime_filters: Arc<[RuntimeFilterBinding]>,
    filter_read: Arc<[ReadColumn]>,
    has_prewhere: bool,
    metrics: Option<Arc<ScanMetrics>>,
    /** Where each morsel starts; morsel `i` ends where `i + 1` starts, the last at [`END`]. */
    starts: Vec<Place>,
}

impl BlockMorsels {
    /**
     * Split the scan of `version`, reading `read` of rows `width` wide (see
     * [`BlocksCursor::new`]), into morsels of at least `morsel_rows` rows.
     */
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        version: Arc<Version>,
        read: Arc<[ReadColumn]>,
        width: usize,
        morsel_rows: u64,
        runtime_filters: Arc<[RuntimeFilterBinding]>,
        filter_read: Arc<[ReadColumn]>,
        has_prewhere: bool,
        metrics: Option<Arc<ScanMetrics>>,
    ) -> BlockMorsels {
        let morsel_rows = morsel_rows.max(1);
        let mut starts = vec![(0, 0, 0)];
        let mut rows = 0u64;
        let mut chunk = 0;
        while let Some(blocks) = version.blocks.chunk(chunk) {
            for (index, block) in blocks.iter().enumerate() {
                let mut offset = 0;
                while block.block.rows - offset + rows >= morsel_rows {
                    offset += morsel_rows - rows;
                    rows = 0;
                    starts.push((chunk, index, offset));
                }
                rows += block.block.rows - offset;
            }
            chunk += 1;
        }
        // A split at the very end leaves no row after it.
        if starts.len() > 1 && rows == 0 {
            starts.pop();
        }
        BlockMorsels {
            version,
            read,
            width,
            runtime_filters,
            filter_read,
            has_prewhere,
            metrics,
            starts,
        }
    }
}

impl ScanMorsels for BlockMorsels {
    fn len(&self) -> usize {
        self.starts.len()
    }

    /**
     * Start reading morsel `morsel`.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` for a morsel past the last.
     */
    fn open(&self, morsel: usize) -> Result<Box<dyn ScanCursor + Send + '_>> {
        let Some(&start) = self.starts.get(morsel) else {
            return Err(Error::internal(format!(
                "morsel {morsel} of a scan of {} morsels",
                self.starts.len()
            )));
        };
        let end = self.starts.get(morsel + 1).copied().unwrap_or(END);
        let version = Arc::clone(&self.version);
        Ok(Box::new(BlocksCursor::between(
            version,
            Arc::clone(&self.read),
            self.width,
            start,
            end,
            false,
            Arc::clone(&self.runtime_filters),
            Arc::clone(&self.filter_read),
            self.has_prewhere,
            self.metrics.clone(),
        )))
    }
}
