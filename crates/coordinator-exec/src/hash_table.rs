use std::hash::{BuildHasher, Hash};
use std::mem::size_of;

use bumpalo::Bump;
use coordinator_columns::{CodesView, Column, ColumnView, OffsetsView, RowSelection};
use coordinator_types::{Collation, DataType, Error, ErrorCode, Result, Value};
use foldhash::fast::FixedState;
use hashbrown::{HashMap, HashTable};

use crate::memory::Reservation;

const EMPTY: u32 = u32::MAX;

/**
 * Convert a group count into a valid `u32` group id strictly below [`EMPTY`] (`u32::MAX`),
 * preventing silent collisions with the empty sentinel or wrap-around to `0`.
 */
#[inline]
fn checked_group_id(id: usize) -> Result<u32> {
    if id < EMPTY as usize {
        Ok(id as u32)
    } else {
        Err(Error::new(
            ErrorCode::SqlLimitExceeded,
            "GROUP BY exceeded maximum 32-bit group id capacity",
        ))
    }
}

/** Group ids assigned to the rows of one input block and the rows that created groups. */
pub(crate) struct KeyBatch {
    pub(crate) ids: Vec<u32>,
    pub(crate) created: Vec<usize>,
}

/** A compact group-key index selected from the bound key types. */
#[allow(clippy::large_enum_variant)]
pub(crate) enum GroupTable {
    Direct {
        values: Vec<u32>,
        null: Option<u32>,
        keys: Vec<Option<u64>>,
    },
    U64 {
        values: HashTable<(u64, u32)>,
        direct: Option<Vec<u32>>,
        time: Option<TimeIndex>,
        null: Option<u32>,
        keys: Vec<Option<(u64, u64)>>,
    },
    U128 {
        values: HashTable<(u128, u32)>,
        null: Option<u32>,
        keys: Vec<Option<(u128, u64)>>,
    },
    Bytes(BytesTable),
    NumericPair(NumericPairs),
}

/** A short integer and a wide identifier fit in two words. A bounded rectangle
 * of observed keys uses direct addressing. Keys outside it retain their full width. */
pub(crate) struct NumericPairs {
    reversed: bool,
    keys: Vec<(u64, u64)>,
    sparse: HashMap<(u64, u64), u32>,
    dense: Option<PairGrid>,
}

pub(crate) struct PairGrid {
    pub(crate) base: (u64, u64),
    pub(crate) width: usize,
    pub(crate) height: usize,
    pub(crate) slots: Vec<u32>,
}

impl PairGrid {
    fn slot(&mut self, (a, b): (u64, u64)) -> Option<&mut u32> {
        let col = b.checked_sub(self.base.1)?;
        if col >= self.width as u64 {
            return None;
        }
        let row = a.checked_sub(self.base.0)?;
        if row >= self.height as u64 {
            return None;
        }
        self.slots.get_mut(row as usize * self.width + col as usize)
    }
}

impl NumericPairs {
    pub(crate) fn result_columns(
        &self,
        types: &[DataType],
        range: std::ops::Range<usize>,
    ) -> Result<Vec<coordinator_columns::ColumnBuffer>> {
        use coordinator_columns::ColumnBuffer;
        let rows = &self.keys[range];
        let ty = &types[usize::from(self.reversed)];
        let narrow = if ty == &DataType::Date {
            ColumnBuffer::from_dates(rows.iter().map(|&(a, _)| a as u16).collect())
        } else {
            let mut out = ColumnBuffer::new(ty);
            out.reserve(rows.len());
            for &(a, _) in rows {
                out.push_u64(a)?;
            }
            out
        };
        let wide = ColumnBuffer::from_u64(rows.iter().map(|&(_, b)| b).collect());
        Ok(if self.reversed {
            vec![wide, narrow]
        } else {
            vec![narrow, wide]
        })
    }

    pub(crate) fn covering_grid(&self) -> Option<&PairGrid> {
        self.dense.as_ref().filter(|_| self.sparse.is_empty())
    }

    pub(crate) fn into_grid(self) -> Option<PairGrid> {
        self.dense
    }

    pub(crate) fn append_result(&mut self, key: (u64, u64)) {
        self.keys.push(key);
    }

    fn intern(&mut self, key: (u64, u64), next: u32, pending: &mut u64) -> (u32, bool) {
        if let Some(slot) = self.dense.as_mut().and_then(|grid| grid.slot(key)) {
            if *slot != EMPTY {
                return (*slot, false);
            }
            *slot = next;
        } else {
            match self.sparse.entry(key) {
                hashbrown::hash_map::Entry::Occupied(e) => return (*e.get(), false),
                hashbrown::hash_map::Entry::Vacant(e) => {
                    e.insert(next);
                    *pending += size_of::<((u64, u64), u32)>() as u64;
                }
            }
        }
        self.keys.push(key);
        *pending += size_of::<(u64, u64)>() as u64;
        (next, true)
    }

    fn batch(&mut self, keys: &[Column], next: usize, held: &mut Reservation) -> Result<KeyBatch> {
        let narrow = &keys[usize::from(self.reversed)];
        let wide = &keys[usize::from(!self.reversed)];
        let mut batch = KeyBatch {
            ids: Vec::with_capacity(narrow.len()),
            created: Vec::new(),
        };
        let mut pending = 0;
        if let (Some((a, ar)), Some((b, br))) = (narrow.buffer(), wide.buffer())
            && let (ColumnView::UInt16(a), ColumnView::UInt64(b)) =
                (a.view().values, b.view().values)
            && let (Some(a), Some(b)) = (ar.contiguous(a), br.contiguous(b))
        {
            if next == 0 && a.len() >= 256 {
                let lo = (
                    *a.iter().min().unwrap() as u64 & !7,
                    *b.iter().min().unwrap() & !255,
                );
                let hi = (
                    *a.iter().max().unwrap() as u64 | 7,
                    *b.iter().max().unwrap() | 255,
                );
                if let Some(width) = (hi.1 - lo.1).checked_add(1)
                    && let Some(area) = (hi.0 - lo.0 + 1).checked_mul(width)
                    && area <= (a.len() * 64).min(1 << 20) as u64
                    && held.grow(area * size_of::<u32>() as u64).is_ok()
                {
                    self.dense = Some(PairGrid {
                        base: lo,
                        width: width as usize,
                        height: (hi.0 - lo.0 + 1) as usize,
                        slots: vec![EMPTY; area as usize],
                    });
                }
            }
            for (row, (&a, &b)) in a.iter().zip(b).enumerate() {
                let next_id = checked_group_id(next + batch.created.len())?;
                let (id, created) = self.intern((u64::from(a), b), next_id, &mut pending);
                if created {
                    batch.created.push(row);
                }
                batch.ids.push(id);
            }
        } else {
            for row in 0..narrow.len() {
                let key = (
                    narrow.as_u64(row).expect("short numeric key"),
                    wide.as_u64(row).expect("wide numeric key"),
                );
                let next_id = checked_group_id(next + batch.created.len())?;
                let (id, created) = self.intern(key, next_id, &mut pending);
                if created {
                    batch.created.push(row);
                }
                batch.ids.push(id);
            }
        }
        held.grow(pending)?;
        Ok(batch)
    }
}

/** A bounded index for rounded timestamps. Discard shared low bits so consecutive
 * time buckets spread across slots. Verify the full key before using a group id.
 * Collisions stay in the ordinary hash table. */
#[derive(Default)]
pub(crate) struct TimeIndex {
    shift: u32,
    slots: Vec<(u32, u32)>,
}

impl TimeIndex {
    fn position(&self, key: u64) -> usize {
        ((key >> self.shift) as usize) & (self.slots.len() - 1)
    }

    pub(crate) fn active(&self) -> bool {
        !self.slots.is_empty()
    }

    fn lookup(&self, key: u64) -> Option<u32> {
        if !self.active() {
            return None;
        }
        let (stored, group) = self.slots[self.position(key)];
        (group != EMPTY && u64::from(stored) == key).then_some(group)
    }

    /** Intern an exact timestamp in its slot. A collision belongs to the hash table. */
    #[inline]
    fn intern(
        &mut self,
        timestamp: u32,
        next: usize,
        keys: &mut Vec<Option<(u64, u64)>>,
        pending: &mut u64,
        hash: impl FnOnce() -> u64,
    ) -> Result<Option<(u32, bool)>> {
        let key = u64::from(timestamp);
        let position = self.position(key);
        let (stored, slot) = &mut self.slots[position];
        if *slot == EMPTY {
            let group = checked_group_id(next)?;
            *stored = timestamp;
            *slot = group;
            keys.push(Some((key, hash())));
            *pending += (size_of::<usize>() + size_of::<Option<(u64, u64)>>()) as u64;
            Ok(Some((group, true)))
        } else {
            Ok((*stored == timestamp).then_some((*slot, false)))
        }
    }
}

/** A group key and its saved hash, retained for a later two-level merge. */
#[derive(Clone, Copy)]
pub(crate) enum StoredGroupKey {
    Null,
    Direct {
        key: u64,
        hash: u64,
    },
    U64 {
        key: u64,
        hash: u64,
    },
    U128 {
        key: u128,
        hash: u64,
    },
    Bytes {
        offset: usize,
        len: usize,
        hash: u64,
    },
}

impl StoredGroupKey {
    pub(crate) fn partition(self) -> u8 {
        let hash = match self {
            Self::Null => 0,
            Self::Direct { hash, .. } | Self::U64 { hash, .. } | Self::U128 { hash, .. } => hash,
            Self::Bytes { hash, .. } => hash,
        };
        (hash >> 56) as u8
    }
}

#[derive(Clone, Copy)]
struct ByteKey {
    offset: usize,
    len: usize,
    group: u32,
}

pub(crate) struct BytesTable {
    arena: Bump,
    values: HashTable<ByteKey>,
    null: Option<u32>,
    keys: Vec<Option<(u64, ByteKey)>>,
    packed: bool,
    scratch: Vec<u8>,
    previous: Option<ByteKey>,
    types: Vec<DataType>,
    collations: Vec<Collation>,
    dictionaries: Vec<Option<HashMap<Box<[u8]>, u32>>>,
    coded_groups: HashMap<Box<[u8]>, u32>,
    pair_groups: HashMap<(u64, u64), u32>,
    /** Two inline label/group pairs per integer in a small dense range. */
    #[allow(clippy::type_complexity)]
    pair_slots: Option<(u64, Vec<[(u32, u32); 2]>)>,
    labels: HashMap<Box<[u8]>, u64>,
    pair_layout: Option<PairLayout>,
}

/** The canonical packed bytes fully describe a pair of non-null unsigned or string keys. */
#[derive(Clone, Copy)]
enum PairLayout {
    TextFirst,
    TextLast,
    Numbers,
}

impl PairLayout {
    fn for_types(types: &[DataType]) -> Option<Self> {
        let [first, second] = types else { return None };
        let unsigned = |t: &DataType| {
            matches!(
                t,
                DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Date
                    | DataType::DateTime(_)
            )
        };
        match (
            first.remove_low_cardinality(),
            second.remove_low_cardinality(),
        ) {
            (DataType::String | DataType::FixedString(_), t) if unsigned(t) => {
                Some(Self::TextFirst)
            }
            (t, DataType::String | DataType::FixedString(_)) if unsigned(t) => Some(Self::TextLast),
            (x, y) if unsigned(x) && unsigned(y) => Some(Self::Numbers),
            _ => None,
        }
    }

    fn pack(self, text: &[u8], first: u64, second: u64, out: &mut Vec<u8>) {
        fn number(out: &mut Vec<u8>, v: u64) {
            out.push(0);
            out.extend_from_slice(&v.to_le_bytes());
        }
        fn string(out: &mut Vec<u8>, text: &[u8]) {
            number(out, text.len() as u64);
            out.extend_from_slice(text);
        }
        out.clear();
        match self {
            Self::TextFirst => {
                string(out, text);
                number(out, second);
            }
            Self::TextLast => {
                number(out, second);
                string(out, text);
            }
            Self::Numbers => {
                number(out, first);
                number(out, second);
            }
        }
    }

    fn fields(self, bytes: &[u8]) -> [PairField<'_>; 2] {
        let number = |at| {
            PairField::Number(u64::from_le_bytes(
                bytes[at..at + 8].try_into().expect("eight packed bytes"),
            ))
        };
        match self {
            Self::TextFirst => {
                let end = bytes.len() - 9;
                [PairField::Text(&bytes[9..end]), number(end + 1)]
            }
            Self::TextLast => [number(1), PairField::Text(&bytes[18..])],
            Self::Numbers => [number(1), number(10)],
        }
    }
}

pub(crate) enum PairField<'a> {
    Number(u64),
    Text(&'a [u8]),
}

impl PairField<'_> {
    fn value(self) -> Value {
        match self {
            Self::Number(value) => Value::UInt64(value),
            Self::Text(bytes) => Value::string(bytes),
        }
    }

    pub(crate) fn append(self, column: &mut coordinator_columns::ColumnBuffer) -> Result<()> {
        match self {
            Self::Number(value) => column.push_u64(value),
            Self::Text(bytes) => column.push_bytes(bytes),
        }
    }
}

/** Map dense narrow keys to group ids without reinterpreting each value's type. */
fn intern_small_unsigned<T: Copy + Into<usize>>(
    values: &mut [u32],
    keys: &mut Vec<Option<u64>>,
    null: &mut Option<u32>,
    nulls: Option<&[u8]>,
    input: &[T],
    selection: &RowSelection,
    next_group: usize,
) -> Result<KeyBatch> {
    let rows = selection.len(input.len());
    let mut batch = KeyBatch {
        ids: Vec::with_capacity(rows),
        created: Vec::new(),
    };
    if !keys.is_empty()
        && let Some(input) = selection.contiguous(input)
    {
        // With an established dictionary the common case is a read-only gather.
        let id = |key: T| values.get(key.into()).copied().unwrap_or(EMPTY);
        if let Some(flags) = nulls {
            let flags = selection
                .contiguous(flags)
                .expect("null flags follow the key selection");
            let missing = null.unwrap_or(EMPTY);
            batch.ids.extend(
                input.iter().zip(flags).map(
                    |(&key, &flag)| {
                        if flag == 0 { id(key) } else { missing }
                    },
                ),
            );
        } else {
            batch.ids.extend(input.iter().copied().map(id));
        }
        if !batch.ids.contains(&EMPTY) {
            return Ok(batch);
        }
        batch.ids.clear();
    }
    for row in 0..rows {
        let source = selection.source_row(row);
        if nulls.is_some_and(|flags| flags[source] != 0) {
            let group = match *null {
                Some(group) => group,
                None => {
                    let group = checked_group_id(next_group + batch.created.len())?;
                    *null = Some(group);
                    keys.push(None);
                    batch.created.push(row);
                    group
                }
            };
            batch.ids.push(group);
            continue;
        }
        let key = input[source].into();
        let slot = values
            .get_mut(key)
            .ok_or_else(|| Error::internal("a direct group key exceeds its table"))?;
        if *slot == EMPTY {
            *slot = checked_group_id(next_group + batch.created.len())?;
            keys.push(Some(key as u64));
            batch.created.push(row);
        }
        batch.ids.push(*slot);
    }
    Ok(batch)
}

impl GroupTable {
    /** Build a specialized table, or return `None` for the canonical generic-key path. */
    pub(crate) fn new(types: &[DataType], collations: &[Collation]) -> Option<Self> {
        if types.iter().zip(collations).any(|(ty, collation)| {
            *collation != Collation::Binary
                || matches!(
                    ty.remove_low_cardinality_recursive().remove_nullable(),
                    DataType::Array(_)
                        | DataType::Map(_)
                        | DataType::Tuple(_)
                        | DataType::Variant(_)
                        | DataType::Dynamic { .. }
                        | DataType::Json(_)
                        | DataType::Bitmap
                )
        }) {
            return None;
        }
        if types.is_empty() {
            return Some(Self::Direct {
                values: Vec::new(),
                null: None,
                keys: Vec::new(),
            });
        }
        if types.len() == 1 {
            let without_dictionary = types[0].remove_low_cardinality_recursive();
            let ty = without_dictionary.remove_nullable();
            let direct = match ty {
                DataType::Bool | DataType::UInt8 => Some(1usize << 8),
                DataType::UInt16 | DataType::Date => Some(1usize << 16),
                _ => None,
            };
            if let Some(size) = direct {
                return Some(Self::Direct {
                    values: vec![EMPTY; size],
                    null: None,
                    keys: Vec::new(),
                });
            }
            if is_string(ty) || matches!(ty, DataType::FixedString(_)) {
                return Some(Self::Bytes(BytesTable::new(
                    false,
                    types.to_vec(),
                    collations.to_vec(),
                )));
            }
            if is_u64_key(ty) {
                return Some(Self::U64 {
                    values: HashTable::new(),
                    direct: Some(Vec::new()),
                    time: matches!(ty, DataType::DateTime(_)).then(TimeIndex::default),
                    null: None,
                    keys: Vec::new(),
                });
            }
            if matches!(ty, DataType::UInt128 | DataType::Int128) {
                return Some(Self::U128 {
                    values: HashTable::new(),
                    null: None,
                    keys: Vec::new(),
                });
            }
        }
        if matches!(
            types,
            [DataType::UInt16 | DataType::Date, DataType::UInt64]
                | [DataType::UInt64, DataType::UInt16 | DataType::Date]
        ) {
            return Some(Self::NumericPair(NumericPairs {
                reversed: types[0] == DataType::UInt64,
                keys: Vec::new(),
                sparse: HashMap::new(),
                dense: None,
            }));
        }
        if types.iter().all(|ty| {
            let without_dictionary = ty.remove_low_cardinality_recursive();
            let ty = without_dictionary.remove_nullable();
            is_u64_key(ty)
                || matches!(ty, DataType::UInt128 | DataType::Int128)
                || is_string(ty)
                || matches!(ty, DataType::FixedString(_))
        }) {
            return Some(Self::Bytes(BytesTable::new(
                true,
                types.to_vec(),
                collations.to_vec(),
            )));
        }
        None
    }

    /** Intern one evaluated key column or a tuple of key columns without row materialization. */
    pub(crate) fn intern_block(
        &mut self,
        columns: &[Column],
        next_group: usize,
        held: &mut Reservation,
    ) -> Result<KeyBatch> {
        let rows = columns.first().map_or(1, Column::len);
        if rows > 1 && !columns.is_empty() && columns.iter().all(|c| c.constant_value().is_some()) {
            let keys = columns
                .iter()
                .map(|column| column.slice(0..1))
                .collect::<Vec<_>>();
            let mut batch = self.intern_block(&keys, next_group, held)?;
            batch.ids.resize(rows, batch.ids[0]);
            return Ok(batch);
        }
        if let Self::NumericPair(table) = self {
            return table.batch(columns, next_group, held);
        }
        if let Self::Bytes(table) = self {
            if table.packed {
                return table.intern_packed_block(columns, next_group, held);
            }
            let mut batch = KeyBatch {
                ids: Vec::new(),
                created: Vec::new(),
            };
            let mut pending = 0;
            if let Some(ids) = columns[0].map_string_cycles(|row, _| {
                table.intern(
                    columns,
                    row,
                    next_group + batch.created.len(),
                    &mut batch,
                    &mut pending,
                )
            })? {
                batch.ids = ids;
                held.grow(pending)?;
                return Ok(batch);
            }
        }
        if let Self::Direct { values, keys, null } = self
            && let Some((buffer, selection)) = columns.first().and_then(Column::buffer)
        {
            let view = buffer.view();
            let batch = match view.values {
                ColumnView::UInt8(input) => Some(intern_small_unsigned(
                    values, keys, null, view.nulls, input, selection, next_group,
                )?),
                ColumnView::UInt16(input) => Some(intern_small_unsigned(
                    values, keys, null, view.nulls, input, selection, next_group,
                )?),
                _ => None,
            };
            if let Some(batch) = batch {
                held.grow(
                    (batch.created.len() * (size_of::<u32>() + size_of::<Option<u64>>())) as u64,
                )?;
                return Ok(batch);
            }
        }
        let mut batch = KeyBatch {
            ids: Vec::with_capacity(rows),
            created: Vec::new(),
        };
        let mut pending = 0u64;
        if let Self::U64 {
            values,
            direct,
            time,
            null,
            keys,
        } = self
            && let Some((buffer, selection)) = columns[0].buffer()
            && let view = buffer.view()
        {
            if columns[0].data_type() == &DataType::Int64
                && let ColumnView::Int64(input) = view.values
                && let Some(input) = selection.contiguous(input)
                && input.len() >= 64
                && input[..8].iter().all(|v| *v == input[0])
            {
                // Consecutive equal keys share the group chosen by the first row of the run.
                for run in input.chunk_by(|a, b| a == b) {
                    let row = batch.ids.len();
                    let key = run[0] as u64;
                    let next = next_group + batch.created.len();
                    let (group, created) = intern_u64(
                        values,
                        direct,
                        None,
                        keys,
                        key,
                        hash_value(key),
                        next,
                        &mut pending,
                    )?;
                    if created {
                        batch.created.push(row);
                    }
                    batch.ids.resize(row + run.len(), group);
                }
                held.grow(pending)?;
                return Ok(batch);
            }
            if let Some(index) = time.as_mut()
                && keys.is_empty()
                && rows >= 512
                && held.limit() == 0
                && let ColumnView::UInt32(input) = view.values
                && let Some(input) = selection.contiguous(input)
                && u64::from(input[0]) >= DIRECT_U64_KEYS
            {
                let first = input[0];
                let differing = input
                    .iter()
                    .take(64)
                    .fold(0, |bits, &value| bits | (value ^ first));
                if differing != 0 {
                    index.shift = differing.trailing_zeros();
                    let mut slots = (rows.saturating_mul(8))
                        .clamp(1024, 65_536)
                        .next_power_of_two();
                    // Coarse time buckets often repeat on adjacent rows. Bound the
                    // working set by the observed span and spacing of the buckets.
                    // Later blocks and irregular timestamps retain the collision path.
                    let sample = &input[..64];
                    if sample.windows(2).filter(|pair| pair[0] == pair[1]).count()
                        >= sample.len() / 2
                    {
                        let spacing = sample
                            .iter()
                            .map(|&v| v.abs_diff(first))
                            .filter(|&v| v > 0)
                            .min()
                            .unwrap();
                        let low = *input.iter().min().expect("nonempty timestamp block");
                        let high = *input.iter().max().expect("nonempty timestamp block");
                        let buckets = ((high - low) / spacing) as usize + 1;
                        slots = slots.min(buckets.clamp(1024, 65_536).next_power_of_two());
                    }
                    held.grow((slots * size_of::<(u32, u32)>()) as u64)?;
                    index.slots = vec![(0, EMPTY); slots];
                    *direct = None;
                }
            }
            if let Some(index) = time.as_mut().filter(|index| index.active())
                && view.nulls.is_none()
                && let ColumnView::UInt32(input) = view.values
                && let Some(input) = selection.contiguous(input)
            {
                // Read the full timestamp and its group in one load. Only new keys
                // and slot collisions need a hash for insertion or lookup.
                for (row, &timestamp) in input.iter().enumerate() {
                    let key = u64::from(timestamp);
                    let next = next_group + batch.created.len();
                    let (group, created) =
                        match index
                            .intern(timestamp, next, keys, &mut pending, || hash_value(key))?
                        {
                            Some(entry) => entry,
                            None => intern_u64(
                                values,
                                direct,
                                None,
                                keys,
                                key,
                                hash_value(key),
                                next,
                                &mut pending,
                            )?,
                        };
                    if created {
                        batch.created.push(row);
                    }
                    batch.ids.push(group);
                }
                held.grow(pending)?;
                return Ok(batch);
            }
            macro_rules! intern_unsigned {
                ($input:expr) => {{
                    if rows >= 512
                        && !keys.is_empty()
                        && let (Some(slots), Some(flags), Some(input)) =
                            (direct.as_ref(), view.nulls, selection.contiguous($input))
                        && let Some(flags) = selection.contiguous(flags)
                    {
                        // Reuse known group IDs without hashing nullable keys. New
                        // values still enter the table in their original row order.
                        let missing = null.unwrap_or(EMPTY);
                        let known = input.iter().zip(flags).all(|(&key, &flag)| {
                            let id = if flag != 0 {
                                missing
                            } else {
                                usize::try_from(u64::from(key))
                                    .ok()
                                    .and_then(|index| slots.get(index))
                                    .copied()
                                    .unwrap_or(EMPTY)
                            };
                            if id == EMPTY {
                                return false;
                            }
                            batch.ids.push(id);
                            true
                        });
                        if known {
                            return Ok(batch);
                        }
                        batch.ids.clear();
                    }
                    if let Some(slots) = direct.as_mut()
                        && view.nulls.is_none()
                        && rows >= 512
                    {
                        let input = $input;
                        let dense = selection.contiguous(input);
                        let maximum = match dense {
                            Some(slice) => {
                                u64::from(slice.iter().copied().max().expect("nonempty batch"))
                            }
                            None => {
                                // Gather filtered keys once. An empty ID marks a key whose
                                // slot must be grown or initialized in first-occurrence order.
                                let mut outside = 0;
                                batch.ids.extend((0..rows).map(|row| {
                                    let key = u64::from(input[selection.source_row(row)]);
                                    if key < slots.len() as u64 {
                                        slots[key as usize]
                                    } else {
                                        outside = outside.max(key);
                                        EMPTY
                                    }
                                }));
                                outside
                            }
                        };
                        if maximum < DIRECT_U64_KEYS {
                            let needed = maximum as usize + 1;
                            if slots.len() < needed {
                                held.grow(((needed - slots.len()) * size_of::<u32>()) as u64)?;
                                slots.resize(needed, EMPTY);
                            }
                            // Gather existing group IDs in one pass. Only previously unseen
                            // keys need a mutable slot and an entry in first-occurrence order.
                            if let Some(slice) = dense {
                                batch
                                    .ids
                                    .extend(slice.iter().map(|&key| slots[key as usize]));
                            }
                            if batch.ids.contains(&EMPTY) {
                                for (row, id) in batch.ids.iter_mut().enumerate() {
                                    if *id != EMPTY {
                                        continue;
                                    }
                                    let key = u64::from(input[selection.source_row(row)]);
                                    let slot = &mut slots[key as usize];
                                    if *slot == EMPTY {
                                        *slot = checked_group_id(next_group + batch.created.len())?;
                                        keys.push(Some((key, hash_value(key))));
                                        batch.created.push(row);
                                    }
                                    *id = *slot;
                                }
                            }
                            held.grow(
                                (batch.created.len()
                                    * (size_of::<usize>() + size_of::<Option<(u64, u64)>>()))
                                    as u64,
                            )?;
                            return Ok(batch);
                        }
                        batch.ids.clear();
                    }
                    let mut previous = None;
                    for row in 0..rows {
                        let source = selection.source_row(row);
                        let next = next_group + batch.created.len();
                        let group = if view.nulls.is_some_and(|flags| flags[source] != 0) {
                            intern_null(null, keys, None, next, row, &mut batch, &mut pending)?
                        } else {
                            let key = u64::from($input[source]);
                            if let Some((last, group)) = previous
                                && last == key
                            {
                                group
                            } else {
                                let (id, created) = intern_u64(
                                    values,
                                    direct,
                                    time.as_mut(),
                                    keys,
                                    key,
                                    hash_value(key),
                                    next,
                                    &mut pending,
                                )?;
                                if created {
                                    batch.created.push(row);
                                }
                                previous = Some((key, id));
                                id
                            }
                        };
                        batch.ids.push(group);
                    }
                    held.grow(pending)?;
                    return Ok(batch);
                }};
            }
            match view.values {
                ColumnView::UInt64(input) => intern_unsigned!(input),
                ColumnView::UInt32(input) => intern_unsigned!(input),
                _ => {}
            }
        }
        for row in 0..rows {
            let next = next_group + batch.created.len();
            let group = match self {
                Self::Direct { values, null, keys } => {
                    let column = columns
                        .first()
                        .ok_or_else(|| Error::internal("a direct group table has no key column"))?;
                    if column.is_null(row) {
                        intern_null(null, keys, None, next, row, &mut batch, &mut pending)?
                    } else {
                        let key = column.as_u64(row).ok_or_else(|| {
                            Error::internal("a direct group key is not an unsigned integer")
                        })? as usize;
                        let slot = values.get_mut(key).ok_or_else(|| {
                            Error::internal("a direct group key exceeds its table")
                        })?;
                        if *slot == EMPTY {
                            let group = checked_group_id(next)?;
                            pending += (size_of::<u32>() + size_of::<Option<u64>>()) as u64;
                            *slot = group;
                            keys.push(Some(key as u64));
                            batch.created.push(row);
                        }
                        *slot
                    }
                }
                Self::U64 {
                    values,
                    direct,
                    time,
                    null,
                    keys,
                } => {
                    let column = &columns[0];
                    if column.is_null(row) {
                        intern_null(null, keys, None, next, row, &mut batch, &mut pending)?
                    } else {
                        let key = u64_key(column, row)?;
                        let (group, created) = intern_u64(
                            values,
                            direct,
                            time.as_mut(),
                            keys,
                            key,
                            hash_value(key),
                            next,
                            &mut pending,
                        )?;
                        if created {
                            batch.created.push(row);
                        }
                        group
                    }
                }
                Self::U128 { values, null, keys } => {
                    let column = &columns[0];
                    if column.is_null(row) {
                        intern_null(null, keys, None, next, row, &mut batch, &mut pending)?
                    } else {
                        let key = u128_key(column, row)?;
                        let hash = hash_value(key);
                        if let Some(entry) = values.find(hash, |(candidate, _)| *candidate == key) {
                            entry.1
                        } else {
                            let group = checked_group_id(next)?;
                            pending += (size_of::<(u128, u32)>()
                                + size_of::<usize>()
                                + size_of::<Option<(u128, u64)>>())
                                as u64;
                            values.insert_unique(hash, (key, group), |(key, _)| hash_value(*key));
                            keys.push(Some((key, hash)));
                            batch.created.push(row);
                            group
                        }
                    }
                }
                Self::NumericPair(_) => unreachable!("handled by the numeric pair batch"),
                Self::Bytes(table) => table.intern(columns, row, next, &mut batch, &mut pending)?,
            };
            batch.ids.push(group);
        }
        held.grow(pending)?;
        Ok(batch)
    }

    /** The group table owns complete keys for these layouts until the result is read. */
    pub(crate) fn packed_pair_count(&self) -> Option<usize> {
        match self {
            Self::NumericPair(table) => Some(table.keys.len()),
            Self::Bytes(table) if table.pair_layout.is_some() => Some(table.keys.len()),
            _ => None,
        }
    }

    pub(crate) fn packed_pair_values(&self, group: usize) -> Option<Vec<Value>> {
        Some(
            self.packed_pair_fields(group)?
                .into_iter()
                .map(PairField::value)
                .collect(),
        )
    }

    pub(crate) fn packed_pair_fields(&self, group: usize) -> Option<[PairField<'_>; 2]> {
        if let Self::NumericPair(table) = self {
            let (a, b) = table.keys[group];
            let (a, b) = if table.reversed { (b, a) } else { (a, b) };
            return Some([PairField::Number(a), PairField::Number(b)]);
        }
        let Self::Bytes(table) = self else {
            return None;
        };
        let layout = table.pair_layout?;
        let (_, record) = table.keys[group].expect("non-null packed pair");
        // SAFETY: the arena that owns the key is borrowed for the duration of decoding.
        Some(layout.fields(unsafe { table.key_bytes(record) }))
    }

    /** Resolve a previously seen numeric key without rebuilding its stored hash. */
    pub(crate) fn indexed_group(&self, key: u64) -> Option<u32> {
        let Self::U64 { direct, time, .. } = self else {
            return None;
        };
        if let Some(index) = time
            && index.active()
        {
            return index.lookup(key);
        }
        direct
            .as_ref()?
            .get(usize::try_from(key).ok()?)
            .copied()
            .filter(|&id| id != EMPTY)
    }

    /** Read a saved canonical key without rebuilding its scalar values. */
    pub(crate) fn stored_key(&self, group: usize) -> StoredGroupKey {
        match self {
            Self::NumericPair(table) => {
                let (a, b) = table.keys[group];
                let key = (u128::from(a) << 64) | u128::from(b);
                StoredGroupKey::U128 {
                    key,
                    hash: hash_value(key),
                }
            }
            Self::Direct { keys, .. } => match keys[group] {
                Some(key) => StoredGroupKey::Direct {
                    key,
                    hash: hash_value(key),
                },
                None => StoredGroupKey::Null,
            },
            Self::U64 { keys, .. } => match keys[group] {
                Some((key, hash)) => StoredGroupKey::U64 { key, hash },
                None => StoredGroupKey::Null,
            },
            Self::U128 { keys, .. } => match keys[group] {
                Some((key, hash)) => StoredGroupKey::U128 { key, hash },
                None => StoredGroupKey::Null,
            },
            Self::Bytes(table) => match table.keys[group] {
                Some((hash, key)) => StoredGroupKey::Bytes {
                    offset: key.offset,
                    len: key.len,
                    hash,
                },
                None => StoredGroupKey::Null,
            },
        }
    }

    pub(crate) fn stored_keys(&self, groups: usize) -> Vec<StoredGroupKey> {
        (0..groups).map(|group| self.stored_key(group)).collect()
    }

    /** Insert a previously serialized key using its saved hash. */
    pub(crate) fn intern_stored(
        &mut self,
        stored: &StoredGroupKey,
        next: usize,
        pending: &mut u64,
    ) -> Result<(u32, bool)> {
        match (self, stored) {
            (Self::NumericPair(table), StoredGroupKey::U128 { key, .. }) => {
                let next_id = checked_group_id(next)?;
                Ok(table.intern(((key >> 64) as u64, *key as u64), next_id, pending))
            }
            (Self::Direct { null, keys, .. }, StoredGroupKey::Null) => {
                merge_null(null, keys, None, next, pending)
            }
            (Self::U64 { null, keys, .. }, StoredGroupKey::Null) => {
                merge_null(null, keys, None, next, pending)
            }
            (Self::U128 { null, keys, .. }, StoredGroupKey::Null) => {
                merge_null(null, keys, None, next, pending)
            }
            (Self::Bytes(table), StoredGroupKey::Null) => {
                merge_null(&mut table.null, &mut table.keys, None, next, pending)
            }
            (Self::Direct { values, keys, .. }, StoredGroupKey::Direct { key, .. }) => {
                let slot = values.get_mut(*key as usize).ok_or_else(|| {
                    Error::internal("a stored direct group key exceeds its table")
                })?;
                if *slot != EMPTY {
                    return Ok((*slot, false));
                }
                let group = checked_group_id(next)?;
                *pending += (size_of::<u32>() + size_of::<Option<u64>>()) as u64;
                *slot = group;
                keys.push(Some(*key));
                Ok((group, true))
            }
            (
                Self::U64 {
                    values,
                    direct,
                    time,
                    keys,
                    ..
                },
                StoredGroupKey::U64 { key, hash },
            ) => {
                let (group, created) = intern_u64(
                    values,
                    direct,
                    time.as_mut(),
                    keys,
                    *key,
                    *hash,
                    next,
                    pending,
                )?;
                Ok((group, created))
            }
            (Self::U128 { values, keys, .. }, StoredGroupKey::U128 { key, hash }) => {
                if let Some(entry) = values.find(*hash, |(candidate, _)| candidate == key) {
                    return Ok((entry.1, false));
                }
                let group = checked_group_id(next)?;
                *pending += (size_of::<(u128, u32)>()
                    + size_of::<usize>()
                    + size_of::<Option<(u128, u64)>>()) as u64;
                values.insert_unique(*hash, (*key, group), |(key, _)| hash_value(*key));
                keys.push(Some((*key, *hash)));
                Ok((group, true))
            }
            (Self::Bytes(table), StoredGroupKey::Bytes { offset, len, hash }) => {
                // Local pair tables use their two-word index. A partial reused as a
                // merge destination needs a canonical byte index for its existing groups.
                if table.pair_layout.is_some() && table.values.is_empty() && !table.keys.is_empty()
                {
                    *pending +=
                        (table.keys.len() * (size_of::<ByteKey>() + size_of::<usize>())) as u64;
                    table.values.reserve(table.keys.len(), |record| {
                        hash_bytes(unsafe {
                            std::slice::from_raw_parts(record.offset as *const u8, record.len)
                        })
                    });
                    for &(saved, record) in table.keys.iter().flatten() {
                        table.values.insert_unique(saved, record, |r| {
                            hash_bytes(unsafe {
                                std::slice::from_raw_parts(r.offset as *const u8, r.len)
                            })
                        });
                    }
                }
                let key = unsafe { std::slice::from_raw_parts(*offset as *const u8, *len) };
                if let Some(found) = table.values.find(*hash, |candidate| {
                    (unsafe { table.key_bytes(*candidate) }) == key
                }) {
                    return Ok((found.group, false));
                }
                let group = checked_group_id(next)?;
                *pending += (*len
                    + size_of::<ByteKey>()
                    + size_of::<usize>()
                    + size_of::<Option<(u64, ByteKey)>>()) as u64;
                let stored = table.arena.alloc_slice_copy(key);
                let record = ByteKey {
                    offset: stored.as_ptr() as usize,
                    len: stored.len(),
                    group,
                };
                table.values.insert_unique(*hash, record, |record| {
                    hash_bytes(unsafe {
                        std::slice::from_raw_parts(record.offset as *const u8, record.len)
                    })
                });
                table.keys.push(Some((*hash, record)));
                Ok((group, true))
            }
            _ => Err(Error::internal("stored group key does not match its table")),
        }
    }
}

const DIRECT_U64_KEYS: u64 = 1 << 24;

#[allow(clippy::too_many_arguments)]
fn intern_u64(
    values: &mut HashTable<(u64, u32)>,
    direct: &mut Option<Vec<u32>>,
    time: Option<&mut TimeIndex>,
    keys: &mut Vec<Option<(u64, u64)>>,
    key: u64,
    hash: u64,
    next: usize,
    pending: &mut u64,
) -> Result<(u32, bool)> {
    if let Some(index) = time
        && index.active()
        && let Ok(timestamp) = u32::try_from(key)
        && let Some(entry) = index.intern(timestamp, next, keys, pending, || hash)?
    {
        return Ok(entry);
    }
    if let Some(slots) = direct.as_mut()
        && key < DIRECT_U64_KEYS
    {
        let position = key as usize;
        if slots.len() <= position {
            *pending += ((position + 1 - slots.len()) * size_of::<u32>()) as u64;
            slots.resize(position + 1, EMPTY);
        }
        if slots[position] != EMPTY {
            return Ok((slots[position], false));
        }
        let group = checked_group_id(next)?;
        slots[position] = group;
        *pending += (size_of::<usize>() + size_of::<Option<(u64, u64)>>()) as u64;
        keys.push(Some((key, hash)));
        return Ok((group, true));
    }
    if let Some(slots) = direct.take() {
        drop(slots);
        for (group, stored) in keys.iter().enumerate() {
            let Some((key, hash)) = stored else {
                continue;
            };
            let group_id = checked_group_id(group)?;
            *pending += (size_of::<(u64, u32)>() + size_of::<usize>()) as u64;
            values.insert_unique(*hash, (*key, group_id), |(key, _)| hash_value(*key));
        }
    }
    if let Some(entry) = values.find(hash, |(candidate, _)| *candidate == key) {
        return Ok((entry.1, false));
    }
    let group = checked_group_id(next)?;
    *pending +=
        (size_of::<(u64, u32)>() + size_of::<usize>() + size_of::<Option<(u64, u64)>>()) as u64;
    values.insert_unique(hash, (key, group), |(key, _)| hash_value(*key));
    keys.push(Some((key, hash)));
    Ok((group, true))
}

fn merge_null<K>(
    null: &mut Option<u32>,
    keys: &mut Vec<Option<K>>,
    key: Option<K>,
    next: usize,
    pending: &mut u64,
) -> Result<(u32, bool)> {
    if let Some(group) = *null {
        return Ok((group, false));
    }
    let group = checked_group_id(next)?;
    *pending += (size_of::<u32>() + size_of::<Option<K>>()) as u64;
    *null = Some(group);
    keys.push(key);
    Ok((group, true))
}

fn intern_null<K>(
    null: &mut Option<u32>,
    keys: &mut Vec<Option<K>>,
    key: Option<K>,
    next: usize,
    row: usize,
    batch: &mut KeyBatch,
    pending: &mut u64,
) -> Result<u32> {
    if let Some(group) = *null {
        return Ok(group);
    }
    let group = checked_group_id(next)?;
    *pending += (size_of::<u32>() + size_of::<Option<K>>()) as u64;
    *null = Some(group);
    keys.push(key);
    batch.created.push(row);
    Ok(group)
}

impl BytesTable {
    fn new(packed: bool, types: Vec<DataType>, collations: Vec<Collation>) -> Self {
        let dictionaries = types
            .iter()
            .map(|ty| {
                (packed
                    && matches!(ty.remove_nullable(), DataType::LowCardinality(inner)
                if matches!(inner.remove_nullable(), DataType::String)))
                .then(HashMap::new)
            })
            .collect();
        Self {
            arena: Bump::new(),
            values: HashTable::new(),
            null: None,
            keys: Vec::new(),
            packed,
            scratch: Vec::new(),
            previous: None,
            pair_layout: PairLayout::for_types(&types),
            types,
            collations,
            dictionaries,
            coded_groups: HashMap::new(),
            pair_groups: HashMap::new(),
            pair_slots: None,
            labels: HashMap::new(),
        }
    }

    fn intern(
        &mut self,
        columns: &[Column],
        row: usize,
        next: usize,
        batch: &mut KeyBatch,
        pending: &mut u64,
    ) -> Result<u32> {
        if !self.packed && columns[0].is_null(row) {
            return intern_null(
                &mut self.null,
                &mut self.keys,
                None,
                next,
                row,
                batch,
                pending,
            );
        }
        let borrowed;
        let key: &[u8] = if self.packed {
            self.scratch.clear();
            pack_row(
                columns,
                row,
                &self.types,
                &self.collations,
                &mut self.scratch,
            )?;
            &self.scratch
        } else {
            borrowed = columns[0]
                .as_bytes(row)
                .ok_or_else(|| Error::internal("a string group key has no bytes"))?;
            borrowed
        };
        if let Some(previous) = self.previous
            && (unsafe { self.key_bytes(previous) }) == key
        {
            return Ok(previous.group);
        }
        let hash = hash_bytes(key);
        if let Some(found) = self.values.find(hash, |candidate| {
            (unsafe { self.key_bytes(*candidate) }) == key
        }) {
            self.previous = Some(*found);
            return Ok(found.group);
        }
        let group = checked_group_id(next)?;
        *pending += (key.len()
            + size_of::<ByteKey>()
            + size_of::<usize>()
            + size_of::<Option<(u64, ByteKey)>>()) as u64;
        let stored = self.arena.alloc_slice_copy(key);
        let record = ByteKey {
            offset: stored.as_ptr() as usize,
            len: stored.len(),
            group,
        };
        self.values.insert_unique(hash, record, |record| {
            hash_bytes(unsafe {
                std::slice::from_raw_parts(record.offset as *const u8, record.len)
            })
        });
        self.keys.push(Some((hash, record)));
        self.previous = Some(record);
        batch.created.push(row);
        Ok(group)
    }

    /**
     * Serialize every packed key of a block into one contiguous allocation, then intern
     * its slices. Only newly created groups are copied into the long-lived arena.
     */
    fn intern_packed_block(
        &mut self,
        columns: &[Column],
        next_group: usize,
        held: &mut Reservation,
    ) -> Result<KeyBatch> {
        if let Some(batch) = self.intern_pair(columns, next_group, held)? {
            return Ok(batch);
        }
        if let Some(batch) = self.intern_string_pairs(columns, next_group, held)? {
            return Ok(batch);
        }
        if let Some(batch) = self.intern_dictionary_block(columns, next_group, held)? {
            return Ok(batch);
        }
        let rows = columns.first().map_or(1, Column::len);
        let mut offsets = Vec::with_capacity(rows + 1);
        let mut total = 0usize;
        offsets.push(0);
        for row in 0..rows {
            total = total
                .checked_add(packed_row_size(columns, row, &self.types)?)
                .ok_or_else(|| Error::internal("packed group keys exceed addressable memory"))?;
            offsets.push(total);
        }
        let temporary_bytes = total
            .checked_add(rows.saturating_mul(size_of::<usize>()))
            .ok_or_else(|| Error::internal("packed group key metadata exceeds memory"))?;
        held.grow(temporary_bytes as u64)?;
        let result = (|| {
            let mut packed = vec![0u8; total];
            for row in 0..rows {
                let mut position = offsets[row];
                pack_row_with(columns, row, &self.types, |part| {
                    let end = position + part.len();
                    packed[position..end].copy_from_slice(part);
                    position = end;
                })?;
                debug_assert_eq!(position, offsets[row + 1]);
            }

            let mut batch = KeyBatch {
                ids: Vec::with_capacity(rows),
                created: Vec::new(),
            };
            let mut pending = 0u64;
            for row in 0..rows {
                let key = &packed[offsets[row]..offsets[row + 1]];
                let hash = hash_bytes(key);
                let next = next_group + batch.created.len();
                let group = if let Some(found) = self.values.find(hash, |candidate| {
                    (unsafe { self.key_bytes(*candidate) }) == key
                }) {
                    found.group
                } else {
                    let group = checked_group_id(next)?;
                    pending += (key.len()
                        + size_of::<ByteKey>()
                        + size_of::<usize>()
                        + size_of::<Option<(u64, ByteKey)>>())
                        as u64;
                    let stored = self.arena.alloc_slice_copy(key);
                    let record = ByteKey {
                        offset: stored.as_ptr() as usize,
                        len: stored.len(),
                        group,
                    };
                    self.values.insert_unique(hash, record, |record| {
                        hash_bytes(unsafe {
                            std::slice::from_raw_parts(record.offset as *const u8, record.len)
                        })
                    });
                    self.keys.push(Some((hash, record)));
                    batch.created.push(row);
                    group
                };
                batch.ids.push(group);
            }
            held.grow(pending)?;
            Ok(batch)
        })();
        held.shrink(temporary_bytes as u64);
        result
    }

    /** Reuse the id of a repeated binary string pair within one block. Slots borrow
     * the input bytes and compare both strings on a hit, so a collision only replaces a slot. */
    fn intern_string_pairs(
        &mut self,
        columns: &[Column],
        next_group: usize,
        held: &mut Reservation,
    ) -> Result<Option<KeyBatch>> {
        let [left, right] = columns else {
            return Ok(None);
        };
        if self.types != [DataType::String, DataType::String] || left.len() < 256 {
            return Ok(None);
        }
        let gathered = |column: &Column| {
            column.buffer().is_some_and(|(buffer, selection)|
        matches!(selection, RowSelection::Indices(ids) if buffer.len() <= ids.len() / 4))
        };
        if (gathered(left) || gathered(right))
            && [left, right].iter().all(|c| {
                gathered(c) || c.buffer().is_some_and(|(b, _)| b.string_cycles().is_some())
            })
        {
            // Codes are local to this block. Only a pair's first occurrence
            // needs a lookup by its actual bytes in the persistent group table.
            let scratch = (left.len() * 2 * size_of::<u32>()) as u64;
            held.grow(scratch)?;
            let codes = |column: &Column| {
                let mut count = 0usize;
                let ids = column.map_string_cycles(|_, _| {
                    let id = count as u32;
                    count += 1;
                    Ok(id)
                })?;
                Ok::<_, Error>((ids, count))
            };
            if let (Some(a), na) = codes(left)?
                && let (Some(b), nb) = codes(right)?
                && let Some(size) = na.checked_mul(nb)
                && size <= left.len().min(65_536)
            {
                let slot_bytes = (size * size_of::<u32>()) as u64;
                held.grow(slot_bytes)?;
                let mut slots = vec![EMPTY; size];
                let mut batch = KeyBatch {
                    ids: Vec::with_capacity(a.len()),
                    created: Vec::new(),
                };
                let mut pending = 0;
                for (row, (a, b)) in a.into_iter().zip(b).enumerate() {
                    let slot = &mut slots[a as usize * nb + b as usize];
                    if *slot == EMPTY {
                        *slot = self.intern(
                            columns,
                            row,
                            next_group + batch.created.len(),
                            &mut batch,
                            &mut pending,
                        )?;
                    }
                    batch.ids.push(*slot);
                }
                held.shrink(scratch + slot_bytes);
                held.grow(pending)?;
                return Ok(Some(batch));
            }
            held.shrink(scratch);
        }

        // Equal phase ids refer to the same bytes within one input block, including
        // after a join has gathered arbitrary rows from the underlying column.
        if [left, right].iter().all(|column| {
            column
                .buffer()
                .is_some_and(|(buffer, _)| buffer.string_cycles().is_some())
        }) {
            let reservation = left.len().saturating_mul(2 * size_of::<usize>()) as u64;
            held.grow(reservation)?;
            let result = (|| {
                let Some(left_ids) = left.map_string_cycles(|row, _| Ok(row))? else {
                    return Ok(None);
                };
                let Some(right_ids) = right.map_string_cycles(|row, _| Ok(row))? else {
                    return Ok(None);
                };
                self.intern_repeated_pairs(
                    columns,
                    next_group,
                    held,
                    left_ids.iter().copied().zip(right_ids.iter().copied()),
                )
                .map(Some)
            })();
            held.shrink(reservation);
            if let Some(batch) = result? {
                return Ok(Some(batch));
            }
        }
        let left_text = left.string_reader();
        let right_text = right.string_reader();
        let pair = |i| {
            (
                left_text(i).expect("non-null String key"),
                right_text(i).expect("non-null String key"),
            )
        };
        let first = pair(0);
        if !(1..65).any(|i| pair(i) == first) {
            return Ok(None);
        }
        self.intern_repeated_pairs(columns, next_group, held, (0..left.len()).map(&pair))
            .map(Some)
    }

    fn intern_repeated_pairs<K: Copy + Eq + Hash>(
        &mut self,
        columns: &[Column],
        next_group: usize,
        held: &mut Reservation,
        keys: impl ExactSizeIterator<Item = K> + Clone,
    ) -> Result<KeyBatch> {
        let mut batch = KeyBatch {
            ids: Vec::with_capacity(keys.len()),
            created: Vec::new(),
        };
        let mut pending = 0;
        // Joined labels can repeat the same short sequence across a whole block.
        // Verify every pair before interning its first cycle. A differing pair
        // leaves the persistent table untouched and uses the regular cache below.
        let mut probe = keys.clone();
        if let Some(first) = probe.next()
            && let Some(period) = probe.take(64).position(|key| key == first).map(|i| i + 1)
            && period <= keys.len() / 4
        {
            let pattern = keys.clone().take(period).collect::<Vec<_>>();
            if keys
                .clone()
                .skip(period)
                .zip(pattern.iter().cycle())
                .all(|(key, phase)| key == *phase)
            {
                for row in 0..period {
                    let next = next_group + batch.created.len();
                    let group = self.intern(columns, row, next, &mut batch, &mut pending)?;
                    batch.ids.push(group);
                }
                while batch.ids.len() < keys.len() {
                    let count = batch.ids.len().min(keys.len() - batch.ids.len());
                    batch.ids.extend_from_within(..count);
                }
                held.grow(pending)?;
                return Ok(batch);
            }
        }
        let mut slots = [None; 64];
        for (row, key) in keys.enumerate() {
            let slot = &mut slots[hash_value(key) as usize % 64];
            let group = match *slot {
                Some((old, group)) if old == key => group,
                _ => {
                    let next = next_group + batch.created.len();
                    let group = self.intern(columns, row, next, &mut batch, &mut pending)?;
                    *slot = Some((key, group));
                    group
                }
            };
            batch.ids.push(group);
        }
        held.grow(pending)?;
        Ok(batch)
    }

    /** Repeated pairs can be compared as two machine words. Keep the canonical
     * bytes of each new group so parallel merges share the normal representation. */
    fn intern_pair(
        &mut self,
        columns: &[Column],
        next_group: usize,
        held: &mut Reservation,
    ) -> Result<Option<KeyBatch>> {
        let [a, b] = columns else {
            return Ok(None);
        };
        let Some(layout) = self.pair_layout else {
            return Ok(None);
        };
        if !self.values.is_empty() {
            return Ok(None);
        }
        let (first, second, text) = match layout {
            PairLayout::TextFirst => (a, b, true),
            PairLayout::TextLast => (b, a, true),
            PairLayout::Numbers => (a, b, false),
        };
        let mut batch = KeyBatch {
            ids: Vec::with_capacity(a.len()),
            created: Vec::new(),
        };
        let mut pending = 0;
        let mut label_id = |label: &[u8]| {
            if let Some(&id) = self.labels.get(label) {
                return id;
            }
            let id = self.labels.len() as u64;
            pending += (label.len() + size_of::<(Box<[u8]>, u64)>() + 1) as u64;
            self.labels.insert(label.into(), id);
            id
        };
        let codes = if text {
            first.map_string_cycles(|_, bytes| Ok(label_id(bytes)))?
        } else {
            None
        };
        if let Some(codes) = &codes {
            held.grow((codes.len() * size_of::<u64>()) as u64)?;
        }
        let dense = second.buffer().and_then(|(buffer, selection)| {
            let ColumnView::UInt64(values) = buffer.view().values else {
                return None;
            };
            match selection {
                RowSelection::All => Some(values),
                RowSelection::Range { start, end } => Some(&values[*start as usize..*end as usize]),
                _ => None,
            }
        });
        fn u32_view(column: &Column) -> Option<(&[u32], &RowSelection)> {
            let (buffer, selection) = column.buffer()?;
            match buffer.view().values {
                ColumnView::UInt32(values) => Some((values, selection)),
                _ => None,
            }
        }
        let first_u32 = u32_view(first);
        let second_u32 = u32_view(second);
        if next_group == 0 && self.pair_slots.is_none() && a.len() >= 256 {
            let bounds = if text {
                dense.and_then(|v| Some((*v.iter().min()?, *v.iter().max()?)))
            } else {
                // A small sampled range pays for direct slots even on a gather.
                // Later keys outside it and collisions use the existing pair table.
                second_u32.and_then(|(v, selection)| {
                    let (lo, hi) = (0..64)
                        .map(|i| v[selection.source_row(i)])
                        .fold((u32::MAX, 0), |(lo, hi), n| (lo.min(n), hi.max(n)));
                    (hi - lo < 256).then_some((u64::from(lo), u64::from(hi)))
                })
            };
            if let Some((min, max)) = bounds
                && max - min < (a.len() * 2).min(262_144) as u64
            {
                let span = (max - min) as usize + 1;
                held.grow((span * size_of::<[(u32, u32); 2]>()) as u64)?;
                self.pair_slots = Some((min, vec![[(0, EMPTY); 2]; span]));
            }
        }
        let mut key_bytes = 0;
        for row in 0..a.len() {
            let first_id = if let Some(ids) = &codes {
                ids[row]
            } else if text {
                label_id(first.as_bytes(row).expect("binary group key"))
            } else if let Some((values, rows)) = first_u32 {
                u64::from(values[rows.source_row(row)])
            } else {
                first.as_u64(row).expect("unsigned group key")
            };
            let number = match (dense, second_u32) {
                (Some(values), _) => values[row],
                (_, Some((values, rows))) => u64::from(values[rows.source_row(row)]),
                _ => second.as_u64(row).expect("unsigned group key"),
            };
            let slots = self
                .pair_slots
                .as_mut()
                .and_then(|(base, slots)| slots.get_mut(number.wrapping_sub(*base) as usize));
            let mut free = None;
            if let Some(slots) = slots
                && let Ok(label) = u32::try_from(first_id)
            {
                if let Some(&(_, group)) = slots
                    .iter()
                    .find(|&&(key, group)| group != EMPTY && key == label)
                {
                    batch.ids.push(group);
                    continue;
                }
                free = slots.iter_mut().find(|(_, group)| *group == EMPTY);
            }
            // A pair mapped to a direct slot never resides in the overflow table.
            let key = (first_id, number);
            if free.is_none()
                && let Some(&group) = self.pair_groups.get(&key)
            {
                batch.ids.push(group);
                continue;
            }
            let group = checked_group_id(next_group + batch.created.len())?;
            if let Some(slot) = free {
                *slot = (first_id as u32, group);
            } else {
                self.pair_groups.insert(key, group);
                key_bytes += (size_of::<((u64, u64), u32)>() + 1) as u64;
            }
            let label = if text {
                first.as_bytes(row).expect("binary group key")
            } else {
                &[]
            };
            layout.pack(label, first_id, number, &mut self.scratch);
            let hash = hash_bytes(&self.scratch);
            let bytes = self.arena.alloc_slice_copy(&self.scratch);
            self.keys.push(Some((
                hash,
                ByteKey {
                    group,
                    offset: bytes.as_ptr() as usize,
                    len: bytes.len(),
                },
            )));
            key_bytes += (size_of::<Option<(u64, ByteKey)>>() + bytes.len()) as u64;
            batch.created.push(row);
            batch.ids.push(group);
        }
        held.grow(pending + key_bytes)?;
        if let Some(codes) = &codes {
            held.shrink((codes.len() * size_of::<u64>()) as u64);
        }
        Ok(Some(batch))
    }

    /** Keep canonical keys for fallback and parallel merge. Code tuples cache their group ids. */
    fn intern_dictionary_block(
        &mut self,
        columns: &[Column],
        next_group: usize,
        held: &mut Reservation,
    ) -> Result<Option<KeyBatch>> {
        let rows = columns[0].len();
        if rows < 256
            || self.coded_groups.len() >= 65_536
            || !self.dictionaries.iter().any(Option::is_some)
        {
            return Ok(None);
        }
        let mut local = Vec::with_capacity(columns.len());
        for (column, dictionary) in columns.iter().zip(&self.dictionaries) {
            if dictionary.is_none() {
                local.push(None);
                continue;
            }
            let Some((buffer, selection)) = column.buffer() else {
                return Ok(None);
            };
            let view = buffer.view();
            let ColumnView::Dictionary {
                keys,
                codes,
                nullable,
            } = view.values
            else {
                return Ok(None);
            };
            let ColumnView::Strings { ends, bytes } = *keys else {
                return Ok(None);
            };
            let count = match ends {
                OffsetsView::U32(ends) => ends.len(),
                OffsetsView::U64(ends) => ends.len(),
            };
            if count > (rows / 16).min(1024)
                || bytes.len() > 256 * 1024
                || dictionary.as_ref().unwrap().len() + count > 4096
            {
                return Ok(None);
            }
            local.push(Some((
                ends, bytes, count, codes, nullable, view.nulls, selection,
            )));
        }

        let mut maps = Vec::with_capacity(local.len());
        for (entry, dictionary) in local.into_iter().zip(&mut self.dictionaries) {
            let Some((ends, bytes, count, codes, nullable, nulls, selection)) = entry else {
                maps.push(None);
                continue;
            };
            let dictionary = dictionary.as_mut().unwrap();
            let mut ids = Vec::with_capacity(count);
            let mut start = 0;
            for code in 0..count {
                let end = ends.end(code);
                let key = &bytes[start..end];
                start = end;
                let id = if nullable && code == 0 {
                    0
                } else if let Some(&id) = dictionary.get(key) {
                    id
                } else {
                    let id = dictionary.len() as u32 + 1;
                    held.grow((key.len() + size_of::<(Box<[u8]>, u32)>()) as u64)?;
                    dictionary.insert(key.into(), id);
                    id
                };
                ids.push(id);
            }
            maps.push(Some(DictionaryCodes {
                ids,
                codes,
                selection,
                nulls,
            }));
        }
        let mut key = Vec::new();
        let mut sample = hashbrown::HashSet::new();
        for row in (0..rows).step_by(rows.div_ceil(128)) {
            pack_coded_group(columns, &self.types, &maps, row, &mut key)?;
            sample.insert(hash_bytes(&key));
        }
        if sample.len() > 64 {
            return Ok(None);
        }
        let mut batch = KeyBatch {
            ids: Vec::with_capacity(rows),
            created: Vec::new(),
        };
        let mut pending = 0;
        for row in 0..rows {
            pack_coded_group(columns, &self.types, &maps, row, &mut key)?;
            let id = if let Some(&id) = self.coded_groups.get(key.as_slice()) {
                id
            } else {
                let next = next_group + batch.created.len();
                let id = self.intern(columns, row, next, &mut batch, &mut pending)?;
                if self.coded_groups.len() < 65_536 {
                    pending += (key.len() + size_of::<(Box<[u8]>, u32)>()) as u64;
                    self.coded_groups.insert(key.as_slice().into(), id);
                }
                id
            };
            batch.ids.push(id);
        }
        held.grow(pending)?;
        Ok(Some(batch))
    }

    /** The bump allocations remain at stable addresses when the table itself moves. */
    unsafe fn key_bytes(&self, key: ByteKey) -> &[u8] {
        unsafe { std::slice::from_raw_parts(key.offset as *const u8, key.len) }
    }
}

struct DictionaryCodes<'a> {
    ids: Vec<u32>,
    codes: CodesView<'a>,
    selection: &'a RowSelection,
    nulls: Option<&'a [u8]>,
}

fn pack_coded_group(
    columns: &[Column],
    types: &[DataType],
    maps: &[Option<DictionaryCodes<'_>>],
    row: usize,
    out: &mut Vec<u8>,
) -> Result<()> {
    out.clear();
    for ((column, ty), map) in columns.iter().zip(types).zip(maps) {
        if let Some(map) = map {
            let source = map.selection.source_row(row);
            let id = if map.nulls.is_some_and(|nulls| nulls[source] != 0) {
                0
            } else {
                map.ids[map.codes.get(source)]
            };
            out.extend_from_slice(&id.to_le_bytes());
        } else {
            pack_component(column, row, ty, &mut |part| out.extend_from_slice(part))?;
        }
    }
    Ok(())
}

fn is_string(ty: &DataType) -> bool {
    matches!(ty, DataType::String)
}

fn is_u64_key(ty: &DataType) -> bool {
    matches!(
        ty,
        DataType::Bool
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::BFloat16
            | DataType::Date
            | DataType::Date32
            | DataType::DateTime(_)
            | DataType::DateTime64(..)
            | DataType::Time
            | DataType::Time64(_)
            | DataType::Interval(_)
            | DataType::Enum8(_)
            | DataType::Enum16(_)
            | DataType::IPv4
    )
}

pub(crate) fn u64_key(column: &Column, row: usize) -> Result<u64> {
    let ty = column.data_type().base();
    Ok(match ty {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Date32
        | DataType::Time
        | DataType::DateTime64(..)
        | DataType::Time64(_)
        | DataType::Interval(_)
        | DataType::Enum8(_)
        | DataType::Enum16(_) => column.as_i64(row).ok_or_else(|| {
            Error::internal("a signed group key does not expose its integer value")
        })? as u64,
        DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
            let value = column
                .as_f64(row)
                .ok_or_else(|| Error::internal("a floating group key does not expose its value"))?;
            if value.is_nan() {
                f64::NAN.to_bits()
            } else {
                value.to_bits()
            }
        }
        _ => column.as_u64(row).ok_or_else(|| {
            Error::internal("a group key does not expose its unsigned integer value")
        })?,
    })
}

fn u128_key(column: &Column, row: usize) -> Result<u128> {
    if let Some((buffer, selection)) = column.buffer() {
        let source = selection.source_row(row);
        return match buffer.view().values {
            ColumnView::UInt128(values) => Ok(values[source]),
            ColumnView::Int128(values) => Ok(values[source] as u128),
            _ => Err(Error::internal("a wide group key has no wide typed buffer")),
        };
    }
    match column.value(row)? {
        value @ Value::UInt128(_) => value
            .as_u128()
            .ok_or_else(|| Error::internal("a wide unsigned group key has no wide value")),
        value @ Value::Int128(_) => value
            .as_i128()
            .map(|value| value as u128)
            .ok_or_else(|| Error::internal("a wide signed group key has no wide value")),
        _ => Err(Error::internal("a wide group key has no wide value")),
    }
}

fn packed_row_size(columns: &[Column], row: usize, types: &[DataType]) -> Result<usize> {
    let mut size = 0usize;
    for (column, ty) in columns.iter().zip(types) {
        size += 1;
        if column.is_null(row) {
            continue;
        }
        let base = ty.base();
        size += if is_string(base) || matches!(base, DataType::FixedString(_)) {
            size_of::<u64>()
                + column
                    .as_bytes(row)
                    .ok_or_else(|| Error::internal("a packed string key has no bytes"))?
                    .len()
        } else if matches!(base, DataType::UInt128 | DataType::Int128) {
            size_of::<u128>()
        } else {
            size_of::<u64>()
        };
    }
    Ok(size)
}

fn pack_row(
    columns: &[Column],
    row: usize,
    types: &[DataType],
    _collations: &[Collation],
    out: &mut Vec<u8>,
) -> Result<()> {
    pack_row_with(columns, row, types, |part| out.extend_from_slice(part))
}

fn pack_row_with(
    columns: &[Column],
    row: usize,
    types: &[DataType],
    mut write: impl FnMut(&[u8]),
) -> Result<()> {
    for (column, ty) in columns.iter().zip(types) {
        pack_component(column, row, ty, &mut write)?;
    }
    Ok(())
}

fn pack_component(
    column: &Column,
    row: usize,
    ty: &DataType,
    write: &mut impl FnMut(&[u8]),
) -> Result<()> {
    let null = column.is_null(row);
    write(&[u8::from(null)]);
    if null {
        return Ok(());
    }
    let base = ty.base();
    if is_string(base) || matches!(base, DataType::FixedString(_)) {
        let bytes = column
            .as_bytes(row)
            .ok_or_else(|| Error::internal("a packed string key has no bytes"))?;
        write(&(bytes.len() as u64).to_le_bytes());
        write(bytes);
    } else if matches!(base, DataType::UInt128 | DataType::Int128) {
        write(&u128_key(column, row)?.to_le_bytes());
    } else {
        write(&u64_key(column, row)?.to_le_bytes());
    }
    Ok(())
}

pub(crate) fn hash_value(value: impl Hash) -> u64 {
    FixedState::default().hash_one(&value)
}

fn hash_bytes(value: &[u8]) -> u64 {
    hash_value(value)
}
