/*!
 * Pinned snapshot row-address materialization ([`AddressSnapshot`], [`AddressedCursor`]),
 * shared by vector search, full-text search, ranked scans, and distributed late
 * materialization by [`RowLocator`].
 */

use std::collections::{BTreeMap, HashMap};
use std::mem::size_of;
use std::sync::Arc;

use coordinator_columns::{
    Block as ColumnBlock, BlockSchema as ColumnBlockSchema, Column, ColumnBuffer, RowSelection,
};
use coordinator_files::FileStore;
use coordinator_memory::{MemoryTracker, Reservation};
use coordinator_storage::{
    IndexFilter, RowLocator, ScanCursor, ScanMetrics, VectorAddress, VectorCandidate,
    VectorCandidateCursor, VectorMaterialization,
};
use coordinator_types::{Result, Row};
use roaring::RoaringTreemap;

use crate::cache::PartSource;
use crate::observer::Observer;
use crate::tx::TxOverlay;

use super::cursor::{PartSelection, PartsCursor};
use super::granule::scan_block;
use super::metrics::PartTracker;
use super::{ReadSchema, table_block_schema};

pub struct AddressSnapshot {
    pub(crate) files: Arc<dyn FileStore>,
    pub(crate) table_id: u128,
    pub(crate) overlay: Option<Arc<TxOverlay>>,
    pub(crate) schema: Arc<ReadSchema>,
    pub(crate) observer: Option<Arc<dyn Observer>>,
    pub(crate) indexes: Arc<[IndexFilter]>,
    pub(crate) parts: crate::parts::PartList,
    pub(crate) metrics: Option<Arc<ScanMetrics>>,
    pub(crate) part_tracker: Option<Arc<PartTracker>>,
}

impl AddressSnapshot {
    pub(super) fn fetch(
        &self,
        addresses: &[VectorAddress],
        columns: &[usize],
        memory: &MemoryTracker,
    ) -> Result<Box<dyn VectorMaterialization + '_>> {
        Ok(Box::new(self.fetch_cursor(addresses, columns, memory)?))
    }

    pub(super) fn fetch_cursor(
        &self,
        addresses: &[VectorAddress],
        columns: &[usize],
        memory: &MemoryTracker,
    ) -> Result<AddressedCursor<'_>> {
        let mut selected: BTreeMap<usize, RoaringTreemap> = BTreeMap::new();
        for address in addresses {
            let Some(part) = self.parts.get(address.part) else {
                return Err(coordinator_types::Error::internal(
                    "row address names a part outside its snapshot",
                ));
            };
            if address.row >= part.rows {
                return Err(coordinator_types::Error::internal(
                    "row address is outside its part",
                ));
            }
            selected
                .entry(address.part)
                .or_default()
                .insert(address.row);
        }
        let segments = selected
            .into_iter()
            .map(|(part, rows)| (part, PartSelection::Rows(rows)))
            .collect();
        AddressedCursor::new(
            self,
            segments,
            columns.to_vec(),
            false,
            None,
            memory,
            addresses.len(),
        )
    }

    /** Gather payload columns in physical order and expose them in winner order. */
    pub(super) fn fetch_block(
        &self,
        addresses: &[VectorAddress],
        columns: &[usize],
        schema: Arc<ColumnBlockSchema>,
        memory: &MemoryTracker,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<ColumnBlock> {
        let mut cursor = self
            .fetch_cursor(addresses, columns, memory)?
            .without_scan_row_counts();
        let mut order: Vec<_> = (0..addresses.len()).collect();
        order.sort_unstable_by_key(|&i| addresses[i]);
        let mut permutation = vec![0; order.len()];
        let mut next = 0;
        let mut buffers: Vec<_> = schema.types().iter().map(ColumnBuffer::new).collect();
        let mut held = Reservation::new(memory);
        for buffer in &mut buffers {
            buffer.reserve(addresses.len());
        }
        while let Some((part, first, visible, block)) = cursor.next_granule()? {
            check()?;
            for row in 0..block.rows() {
                let expected = order.get(next).copied().ok_or_else(ranked_address_error)?;
                let address = VectorAddress {
                    part,
                    row: first + visible.source_row(row) as u64,
                };
                if addresses[expected] != address {
                    return Err(ranked_address_error());
                }
                permutation[expected] = next as u32;
                next += 1;
            }
            for (&register, buffer) in columns.iter().zip(&mut buffers) {
                let source = block.column(register)?;
                buffer.extend_column(source)?;
            }
            let bytes: u64 = buffers.iter().map(ColumnBuffer::allocated_bytes).sum();
            held.grow(bytes.saturating_sub(held.bytes()))?;
        }
        if next != order.len() {
            return Err(ranked_address_error());
        }
        let selection = RowSelection::indices(permutation);
        let values = buffers
            .into_iter()
            .map(|buffer| Some(Column::new(Arc::new(buffer)).selected(selection.clone())))
            .collect();
        held.grow((addresses.len() * size_of::<u32>()) as u64)?;
        Ok(ColumnBlock::new(schema, values, addresses.len())?.with_reservation(held))
    }

    /**
     * Gather payload `columns` for `locators` in exact input order against this pinned snapshot,
     * supporting duplicate locators, arbitrary column order, memory tracking, and cancellation.
     *
     * # Errors
     *
     * Returns [`ErrorCode::InternalError`] if any column index or locator is out of range or
     * references a deleted row, [`ErrorCode::QueryMemoryLimitExceeded`] if `memory` is exhausted,
     * or cancellation/timeout/storage errors.
     */
    pub(crate) fn fetch_block_by_locators(
        &self,
        locators: &[RowLocator],
        columns: &[usize],
        memory: &MemoryTracker,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<ColumnBlock> {
        let def = &self.schema.shape.def;
        let mut col_types = Vec::with_capacity(columns.len());
        for &col_idx in columns {
            let col_def = def.columns.get(col_idx).ok_or_else(|| {
                coordinator_types::Error::internal(format!(
                    "column index {col_idx} out of bounds for table {}",
                    def.name
                ))
            })?;
            col_types.push(col_def.data_type.clone());
        }
        let schema = Arc::new(ColumnBlockSchema::new(col_types));
        if locators.is_empty() {
            let empty_cols = schema
                .types()
                .iter()
                .map(|ty| Some(Column::new(Arc::new(ColumnBuffer::new(ty)))))
                .collect();
            return ColumnBlock::new(schema, empty_cols, 0);
        }
        if columns.is_empty() {
            return ColumnBlock::new(schema, Vec::new(), locators.len());
        }
        check()?;

        let mut addresses = Vec::with_capacity(locators.len());
        for (i, loc) in locators.iter().enumerate() {
            if i & 1023 == 0 {
                check()?;
            }
            let part = usize::try_from(loc.container)
                .ok()
                .filter(|&p| p < self.parts.len())
                .ok_or_else(|| {
                    coordinator_types::Error::internal(format!(
                        "row locator part {} out of bounds in pinned ColumnStore snapshot",
                        loc.container
                    ))
                })?;
            if loc.row >= self.parts[part].rows {
                return Err(coordinator_types::Error::internal(format!(
                    "row locator ({}, {}) out of bounds in pinned ColumnStore snapshot",
                    loc.container, loc.row
                )));
            }
            addresses.push(VectorAddress { part, row: loc.row });
        }

        let mut read_cols: Vec<usize> = columns
            .iter()
            .copied()
            .filter(|&col_idx| def.stores_column(col_idx))
            .collect();
        read_cols.sort_unstable();
        read_cols.dedup();

        let mut cursor = self
            .fetch_cursor(&addresses, &read_cols, memory)?
            .without_scan_row_counts();
        let mut order: Vec<usize> = (0..addresses.len()).collect();
        order.sort_unstable_by_key(|&i| addresses[i]);
        let mut permutation = vec![0u32; order.len()];
        let mut order_pos = 0usize;
        let mut buf_rows = 0u32;
        let mut buffers: Vec<ColumnBuffer> = schema.types().iter().map(ColumnBuffer::new).collect();
        let mut held = Reservation::new(memory);
        held.grow((locators.len() * size_of::<u32>()) as u64)?;
        for buffer in &mut buffers {
            buffer.reserve(addresses.len());
        }
        while let Some((part, first, visible, block)) = cursor.next_granule()? {
            check()?;
            for row in 0..block.rows() {
                let address = VectorAddress {
                    part,
                    row: first + visible.source_row(row) as u64,
                };
                if order_pos >= order.len() || addresses[order[order_pos]] != address {
                    return Err(ranked_address_error());
                }
                while order_pos < order.len() && addresses[order[order_pos]] == address {
                    permutation[order[order_pos]] = buf_rows;
                    order_pos += 1;
                }
                buf_rows += 1;
            }
            for (&col_idx, buffer) in columns.iter().zip(&mut buffers) {
                if def.stores_column(col_idx) {
                    let source = block.column(col_idx)?;
                    buffer.extend_column(source)?;
                } else {
                    let default_val = def.columns[col_idx].data_type.default_value();
                    for _ in 0..block.rows() {
                        buffer.push(default_val.clone())?;
                    }
                }
            }
            let buf_bytes: u64 = buffers.iter().map(ColumnBuffer::allocated_bytes).sum();
            let total_bytes = buf_bytes.saturating_add((locators.len() * size_of::<u32>()) as u64);
            held.grow(total_bytes.saturating_sub(held.bytes()))?;
        }
        if order_pos != order.len() {
            return Err(ranked_address_error());
        }
        let selection = RowSelection::indices(permutation);
        let values = buffers
            .into_iter()
            .map(|buffer| Some(Column::new(Arc::new(buffer)).selected(selection.clone())))
            .collect();
        Ok(ColumnBlock::new(schema, values, locators.len())?.with_reservation(held))
    }
}

fn ranked_address_error() -> coordinator_types::Error {
    coordinator_types::Error::internal("ranked row disappeared from its snapshot")
}

pub(super) struct AddressedCursor<'a> {
    pub(super) morsels: &'a AddressSnapshot,
    segments: std::vec::IntoIter<(usize, PartSelection)>,
    read: Vec<usize>,
    apply_indexes: bool,
    prewhere: Option<Arc<coordinator_expr::EvalExpr>>,
    count_scan_rows: bool,
    current: Option<(usize, PartsCursor<'a>)>,
    _held: Reservation,
}

impl<'a> AddressedCursor<'a> {
    pub(super) fn new(
        morsels: &'a AddressSnapshot,
        segments: Vec<(usize, PartSelection)>,
        read: Vec<usize>,
        apply_indexes: bool,
        prewhere: Option<Arc<coordinator_expr::EvalExpr>>,
        memory: &MemoryTracker,
        selected_rows: usize,
    ) -> Result<Self> {
        let mut held = Reservation::batched(memory);
        held.grow((selected_rows * size_of::<VectorAddress>()) as u64)?;
        Ok(Self {
            morsels,
            segments: segments.into_iter(),
            read,
            apply_indexes,
            prewhere,
            count_scan_rows: true,
            current: None,
            _held: held,
        })
    }

    /**
     * Suppress granule/row scan counters during Phase-2 late payload materialization while
     * still recording compressed/uncompressed I/O bytes and cache hits via `PartSource`.
     */
    pub(super) fn without_scan_row_counts(mut self) -> Self {
        self.count_scan_rows = false;
        self
    }

    pub(super) fn next(&mut self) -> Result<Option<(VectorAddress, Row)>> {
        loop {
            if let Some((part, rows)) = &mut self.current {
                if let Some(row) = rows.next_row()? {
                    return Ok(Some((
                        VectorAddress {
                            part: *part,
                            row: rows.emitted_row(),
                        },
                        row,
                    )));
                }
                self.current = None;
            }
            if !self.open_next() {
                return Ok(None);
            }
        }
    }

    pub(super) fn next_granule(
        &mut self,
    ) -> Result<Option<(usize, u64, RowSelection, ColumnBlock)>> {
        loop {
            if let Some((part, cursor)) = &mut self.current
                && cursor.reach_visible_granule(true)?
            {
                let scan = cursor.current.as_mut().unwrap();
                let visible = scan.visible.clone();
                let block = scan_block(
                    scan,
                    &cursor.schema.shape.def,
                    &cursor.block_schema,
                    visible.clone(),
                    scan.rows,
                    false,
                )?;
                scan.row = scan.rows;
                return Ok(Some((*part, scan.first, visible, block)));
            }
            if !self.open_next() {
                return Ok(None);
            }
        }
    }

    fn open_next(&mut self) -> bool {
        self.current = self.segments.next().map(|(part, selection)| {
            let indexes = if self.apply_indexes {
                Arc::clone(&self.morsels.indexes)
            } else {
                Arc::<[IndexFilter]>::from([])
            };
            (
                part,
                PartsCursor {
                    source: PartSource::with_overlay(
                        &*self.morsels.files,
                        self.morsels.table_id,
                        self.morsels.overlay.clone(),
                    )
                    .with_metrics(self.morsels.metrics.clone()),
                    shared_files: None,
                    probe_read_ahead: false,
                    block_schema: table_block_schema(&self.morsels.schema),
                    schema: Arc::clone(&self.morsels.schema),
                    observer: self.morsels.observer.as_deref(),
                    read: self.read.clone(),
                    ranges: Vec::new(),
                    indexes,
                    prewhere: self.prewhere.clone(),
                    runtime_filters: Arc::from([]),
                    parts: vec![(Arc::clone(&self.morsels.parts[part]), selection)].into_iter(),
                    current: None,
                    emitted_row: None,
                    sorted: None,
                    include_row_locator: false,
                    part_indices: HashMap::new(),
                    metrics: if self.count_scan_rows {
                        self.morsels.metrics.clone()
                    } else {
                        None
                    },
                    part_tracker: if self.count_scan_rows {
                        self.morsels.part_tracker.clone()
                    } else {
                        None
                    },
                    granules_precounted: true,
                },
            )
        });
        self.current.is_some()
    }
}

impl VectorMaterialization for AddressedCursor<'_> {
    fn next_addressed_row(&mut self) -> Result<Option<(VectorAddress, Row)>> {
        self.next()
    }
}

#[allow(clippy::large_enum_variant)]
pub(super) enum AnnCandidates<'a> {
    Addresses {
        candidates: std::vec::IntoIter<(u64, f64)>,
        part: usize,
        _held: Reservation,
    },
    Materialized {
        scores: HashMap<u64, f64>,
        rows: AddressedCursor<'a>,
        _held: Reservation,
    },
}

impl VectorCandidateCursor for AnnCandidates<'_> {
    fn next_candidate(&mut self) -> Result<Option<VectorCandidate>> {
        match self {
            Self::Addresses {
                candidates, part, ..
            } => Ok(candidates.next().map(|(row, distance)| VectorCandidate {
                address: VectorAddress { part: *part, row },
                distance,
                row: Vec::new(),
            })),
            Self::Materialized { scores, rows, .. } => {
                let Some((address, row)) = rows.next()? else {
                    return Ok(None);
                };
                let distance = scores.remove(&address.row).ok_or_else(|| {
                    coordinator_types::Error::internal(
                        "materialized a row that was not a search candidate",
                    )
                })?;
                Ok(Some(VectorCandidate {
                    address,
                    distance,
                    row,
                }))
            }
        }
    }
}
