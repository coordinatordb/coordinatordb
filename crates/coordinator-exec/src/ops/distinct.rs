use std::collections::HashSet;

use coordinator_columns::Block;
use coordinator_types::{Collation, Result, Row};

use crate::keys::{CellKey, row_key};
use crate::memory::{Reservation, row_bytes};
use crate::runtime::Runtime;
use crate::{BlockCursor, RowCursor};

/** Native two-component keys avoid allocating a vector for every input row.
 * Binary strings share a dictionary across blocks. Numeric columns retain their
 * full width, with NaNs normalized in the same way as a regular DISTINCT key. */
pub(super) struct CompactKeys {
    layout: Layout,
    labels: hashbrown::HashMap<Box<[u8]>, u64>,
    pairs: hashbrown::HashSet<(u64, u64)>,
}

enum Layout {
    Text,
    Numbers,
    TextFloat { text: usize },
}

pub(super) fn float_bits(value: f64) -> u64 {
    if value.is_nan() {
        f64::NAN.to_bits()
    } else {
        value.to_bits()
    }
}

#[derive(Default)]
pub(super) struct FloatKeys {
    spill: hashbrown::HashSet<u64>,
    direct: Option<FloatSlots>,
    pub(super) expected: usize,
    observed: usize,
}

impl FloatKeys {
    pub(super) fn prepare(&mut self, column: &coordinator_columns::Column, held: &Reservation) {
        let len = self.spill.len();
        // Wait for a sizeable, mostly unique prefix. A filtered scan or a LIMIT
        // can yield far fewer rows than the storage estimate.
        if (8192..=1 << 21).contains(&self.expected)
            && held.limit() == 0
            && len >= 4096
            && len >= self.expected / 32
            && len >= self.observed - self.observed / 8
        {
            self.direct = FloatSlots::from_sample(&mut self.spill, self.expected, column);
            self.expected = 0;
        }
        self.observed = self.observed.saturating_add(column.len());
    }

    #[inline]
    pub(super) fn insert(&mut self, value: f64) -> bool {
        let bits = float_bits(value);
        if let Some(direct) = &mut self.direct
            && let Some(fresh) = direct.insert(value, bits)
        {
            return fresh;
        }
        self.spill.insert(bits)
    }

    /** Select the first row for each key. Most irregular inputs use only the hash set. */
    pub(super) fn select(&mut self, values: impl ExactSizeIterator<Item = f64>) -> Vec<u32> {
        let mut keep = Vec::with_capacity(values.len());
        if self.direct.is_some() {
            for (row, value) in values.enumerate() {
                if self.insert(value) {
                    keep.push(row as u32);
                }
            }
        } else {
            for (row, value) in values.enumerate() {
                if self.spill.insert(float_bits(value)) {
                    keep.push(row as u32);
                }
            }
        }
        keep
    }

    pub(super) fn bytes(&self) -> usize {
        self.spill.capacity() * (size_of::<u64>() + 1)
            + self.direct.as_ref().map_or(0, FloatSlots::bytes)
    }
}

/** A bounded direct table for well-spread float keys. The range predicts only a
 * slot: the stored bits decide equality, and all collisions go to the hash set. */
struct FloatSlots {
    low: f64,
    high: f64,
    factor: f64,
    slots: Vec<u64>,
}

impl FloatSlots {
    fn from_sample(
        keys: &mut hashbrown::HashSet<u64>,
        expected: usize,
        upcoming: &coordinator_columns::Column,
    ) -> Option<Self> {
        // The sample only predicts the range. Unseen outliers remain exact in the hash set.
        let (low, high) = keys
            .iter()
            .take(1024)
            .map(|&bits| f64::from_bits(bits))
            .filter(|v| v.is_finite())
            .fold((f64::INFINITY, f64::NEG_INFINITY), |(low, high), v| {
                (low.min(v), high.max(v))
            });
        let count = expected.checked_next_power_of_two()?;
        let span = high - low;
        let factor = (count - 1) as f64 / span;
        if span <= 0.0 || !span.is_finite() || !factor.is_finite() {
            return None;
        }
        // Probe a later block against the observed range. A sorted scan can
        // have many distinct values while its next block is entirely outside it.
        let samples = upcoming.len().min(256);
        let mut inside = 0;
        let mut bins = 0u32;
        for i in 0..samples {
            let value = upcoming
                .as_f64(i * (upcoming.len() / samples))
                .expect("float key");
            if (low..=high).contains(&value) {
                inside += 1;
                let bin = (((value - low) / span * 31.0) as u32).min(31);
                bins |= 1 << bin;
            }
        }
        if inside < samples - samples / 8 || bins.count_ones() < 24 {
            return None;
        }
        let mut table = Self {
            low,
            high,
            factor,
            slots: vec![0; count],
        };
        keys.retain(|&key| table.insert(f64::from_bits(key), key).is_none());
        keys.shrink_to_fit();
        Some(table)
    }

    #[inline]
    fn insert(&mut self, value: f64, bits: u64) -> Option<bool> {
        // Positive zero is the empty marker and lives in the spill set.
        if bits == 0 || !(self.low..=self.high).contains(&value) {
            return None;
        }
        let index = ((value - self.low) * self.factor) as usize;
        let slot = self.slots.get_mut(index)?;
        if *slot == 0 {
            *slot = bits;
            Some(true)
        } else if *slot == bits {
            Some(false)
        } else {
            None
        }
    }

    fn bytes(&self) -> usize {
        self.slots.capacity() * size_of::<u64>()
    }
}

impl CompactKeys {
    pub(super) fn new(
        types: &[coordinator_types::DataType],
        collations: &[Collation],
    ) -> Option<Self> {
        use coordinator_types::DataType;
        let unsigned = |ty: &DataType| {
            matches!(
                ty,
                DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Date
                    | DataType::DateTime(_)
            )
        };
        let float = |ty: &DataType| matches!(ty, DataType::Float32 | DataType::Float64);
        let text = |ty: &DataType| {
            matches!(
                ty.remove_low_cardinality(),
                DataType::String | DataType::FixedString(_)
            )
        };
        if collations.iter().any(|&c| c != Collation::Binary) {
            return None;
        }
        let layout = match types {
            [a] if text(a) => Layout::Text,
            [a, b] if unsigned(a) && unsigned(b) => Layout::Numbers,
            [a, b] if text(a) && float(b) => Layout::TextFloat { text: 0 },
            [a, b] if float(a) && text(b) => Layout::TextFloat { text: 1 },
            _ => return None,
        };
        Some(Self {
            layout,
            labels: Default::default(),
            pairs: Default::default(),
        })
    }

    fn label(&mut self, bytes: &[u8], held: &mut Reservation) -> Result<(u64, bool)> {
        if let Some(&id) = self.labels.get(bytes) {
            return Ok((id, false));
        }
        let id = self.labels.len() as u64;
        let old = self.labels.capacity();
        self.labels.insert(bytes.into(), id);
        held.grow(
            (bytes.len() + (self.labels.capacity() - old) * (size_of::<(Box<[u8]>, u64)>() + 1))
                as u64,
        )?;
        Ok((id, true))
    }

    pub(super) fn insert_row(&mut self, row: &Row, held: &mut Reservation) -> Result<bool> {
        let key = match self.layout {
            Layout::Text => {
                return self
                    .label(row[0].as_bytes().expect("binary key"), held)
                    .map(|(_, fresh)| fresh);
            }
            Layout::Numbers => (
                row[0].as_u64().expect("unsigned key"),
                row[1].as_u64().expect("unsigned key"),
            ),
            Layout::TextFloat { text } => (
                self.label(row[text].as_bytes().expect("binary key"), held)?
                    .0,
                float_bits(row[1 - text].as_f64().expect("float key")),
            ),
        };
        let old = self.pairs.capacity();
        let fresh = self.pairs.insert(key);
        self.reserve_pairs(old, held)?;
        Ok(fresh)
    }

    fn reserve_pairs(&self, old: usize, held: &mut Reservation) -> Result<()> {
        if self.pairs.capacity() > old {
            held.grow(((self.pairs.capacity() - old) * (size_of::<(u64, u64)>() + 1)) as u64)?;
        }
        Ok(())
    }

    pub(super) fn insert_block(&mut self, block: Block, held: &mut Reservation) -> Result<Block> {
        let old = self.pairs.capacity();
        let mut keep = Vec::new();
        match self.layout {
            Layout::Text => {
                let column = block.column(0)?;
                let mut visit = |row: usize, bytes: &[u8]| {
                    if self.label(bytes, held)?.1 {
                        keep.push(row as u32);
                    }
                    Ok(())
                };
                if column.map_string_cycles(&mut visit)?.is_none() {
                    let read = column.string_reader();
                    for i in 0..block.rows() {
                        visit(i, read(i).expect("binary key"))?;
                    }
                }
            }
            Layout::Numbers => {
                let second = block.column(1)?;
                super::aggregate::for_each_u64(block.column(0)?, |row, first| {
                    if self
                        .pairs
                        .insert((first, second.as_u64(row).expect("unsigned key")))
                    {
                        keep.push(row as u32);
                    }
                    Ok(())
                })?;
            }
            Layout::TextFloat { text } => {
                let column = block.column(text)?;
                let floats = block.column(1 - text)?;
                let ids = column
                    .map_string_cycles(|_, bytes| self.label(bytes, held).map(|(id, _)| id))?;
                let read = column.string_reader();
                for i in 0..block.rows() {
                    let id = match &ids {
                        Some(ids) => ids[i],
                        None => self.label(read(i).expect("binary key"), held)?.0,
                    };
                    if self
                        .pairs
                        .insert((id, float_bits(floats.as_f64(i).expect("float key"))))
                    {
                        keep.push(i as u32);
                    }
                }
            }
        }
        self.reserve_pairs(old, held)?;
        if keep.len() == block.rows() {
            Ok(block)
        } else {
            block.selected(coordinator_columns::RowSelection::indices(keep))
        }
    }
}

/**
 * Build a `DISTINCT` over `input`, deduping each output column under
 * `column_collations[i]` (one per column; a shorter list defaults the rest to BINARY,
 * per [`row_key`]'s contract).
 */
pub(crate) fn distinct<'a>(
    input: Box<dyn RowCursor + 'a>,
    column_collations: &'a [Collation],
) -> Box<dyn RowCursor + 'a> {
    Box::new(DistinctCursor {
        input,
        seen: HashSet::new(),
        column_collations,
        held: None,
    })
}

/**
 * The `DISTINCT` cursor: streams `input` and emits each row whose whole-row key is new.
 * Rows are emitted in input order as soon as they are first seen; only their keys are kept.
 */
struct DistinctCursor<'a> {
    /** The rows to deduplicate. */
    input: Box<dyn RowCursor + 'a>,
    /**
     * The set of row keys already emitted. Grows with the number of DISTINCT rows —
     * bounded by the result cardinality, the one materialization DISTINCT requires.
     */
    seen: HashSet<Vec<CellKey>>,
    /**
     * Per-output-column collating sequence for the duplicate comparison, resolved by
     * the planner (borrowed from the plan node, so no per-row allocation).
     */
    column_collations: &'a [Collation],
    /** The memory `seen` takes against the statement's budget; made on the first pull. */
    held: Option<Reservation>,
}

impl RowCursor for DistinctCursor<'_> {
    fn next_row(&mut self, rt: &mut Runtime) -> Result<Option<Row>> {
        // Pull until a not-yet-seen row appears or the input is exhausted.
        while let Some(row) = self.input.next_row(rt)? {
            let key = row_key(&row, self.column_collations);
            let bytes = row_bytes(&key);
            if self.seen.insert(key) {
                self.held
                    .get_or_insert_with(|| Reservation::new(rt.memory()))
                    .grow(bytes)?;
                return Ok(Some(row));
            }
        }
        Ok(None)
    }
}

pub(crate) fn block_distinct<'a>(
    input: Box<dyn BlockCursor + 'a>,
    column_collations: &'a [Collation],
) -> Box<dyn BlockCursor + 'a> {
    let schema = input.schema();
    Box::new(BlockDistinct {
        input,
        seen: super::parallel::DistinctKeys::with_collations(
            schema.as_ref().map_or(&[], |schema| schema.types()),
            column_collations,
        ),
        column_collations,
        held: None,
    })
}

struct BlockDistinct<'a> {
    input: Box<dyn BlockCursor + 'a>,
    seen: super::parallel::DistinctKeys,
    column_collations: &'a [Collation],
    held: Option<Reservation>,
}

impl BlockCursor for BlockDistinct<'_> {
    fn schema(&self) -> Option<std::sync::Arc<coordinator_columns::BlockSchema>> {
        self.input.schema()
    }

    fn next_block(&mut self, rt: &mut Runtime) -> Result<Option<Block>> {
        rt.check_deadline()?;
        let Some(block) = self.input.next_block(rt)? else {
            return Ok(None);
        };
        self.seen
            .insert_block(
                block,
                self.column_collations,
                self.held
                    .get_or_insert_with(|| Reservation::batched(rt.memory())),
            )
            .map(Some)
    }
}
