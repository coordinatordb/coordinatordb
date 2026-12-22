/*! Per-group aggregate state, DISTINCT tracking sets, and ordered aggregate buffers. */
use std::mem::size_of;

use coordinator_columns::{Column, ColumnView};
use coordinator_expr::{AggregateAccumulator, AggregateCall, SortKey};
use coordinator_types::{Collation, DataType, Error, Result, Value};

use crate::context::EvalCtx;
use crate::keys::{BlockKey, CellKey, cell_key};
use crate::memory::{Reservation, row_bytes};

use super::for_each_u64;

pub(crate) struct GroupState {
    /** The evaluated GROUP BY values of the group's first row, emitted as the row prefix. */
    pub(crate) key_vals: Vec<Value>,
    /** One state per aggregate call, in `Aggregate::aggregates` order. */
    pub(crate) aggs: Vec<AggState>,
    /** First logical input position that formed the group. */
    pub(in crate::ops) first: u128,
}

impl GroupState {
    /**
     * A fresh group: retain its key values and build each accumulator, with a
     * DISTINCT set only for calls that request deduplication.
     */
    pub(in crate::ops) fn new(key_vals: Vec<Value>, calls: &[AggregateCall]) -> GroupState {
        GroupState {
            key_vals,
            aggs: calls.iter().map(AggState::new).collect(),
            first: u128::MAX,
        }
    }

    /**
     * The bytes a new group takes besides its accumulators: the group itself, its key
     * values (`key_vals`), its canonical key (`key`) and index in the group index, and its
     * `calls` aggregate states (whose accumulators [`AggState::bytes`] counts).
     */
    #[inline]
    pub(super) fn bytes(key_vals: &[Value], key: &[CellKey], calls: usize) -> usize {
        size_of::<GroupState>()
            + (row_bytes(key_vals) + row_bytes(key)) as usize
            + size_of::<usize>()
            + calls * size_of::<AggState>()
    }

    /**
     * The bytes the group counts against the memory budget, with `key` its canonical key
     * in the group index: what [`ingest_row`] reserved for it, as its accumulators hold
     * now.
     */
    pub(crate) fn held_bytes(&self, key: &[CellKey]) -> usize {
        GroupState::bytes(&self.key_vals, key, self.aggs.len())
            + self.aggs.iter().map(AggState::bytes).sum::<usize>()
    }
}

type DistinctHashSet<T> = hashbrown::HashSet<T, foldhash::fast::FixedState>;

pub(super) enum DistinctValues {
    U64(DistinctHashSet<u64>),
    I64(DistinctHashSet<i64>),
    F64(DistinctHashSet<u64>),
    String(DistinctHashSet<Box<[u8]>>),
    Generic(DistinctHashSet<Vec<BlockKey>>),
}

/** Exact distinct history with primitive/string paths and a tuple fallback. */
pub(crate) struct DistinctSet {
    pub(super) values: DistinctValues,
    pub(super) dense_unsigned: Option<Box<crate::ops::parallel::DistinctKeys>>,
    null: bool,
}

/** The in-memory count can finalize directly from a typed set. */
pub(in crate::ops) fn is_distinct_count(call: &AggregateCall) -> bool {
    call.distinct
        && call.order_by.is_empty()
        && call.func.is_row_count()
        && DistinctSet::new(call).cardinality().is_some()
}

impl DistinctSet {
    fn new(call: &AggregateCall) -> Self {
        let binary = call
            .arg_collations
            .first()
            .copied()
            .unwrap_or(Collation::Binary)
            == Collation::Binary;
        let values = if call.args.len() == 1 && binary {
            match call.arg_types[0].base() {
                DataType::Bool
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Date
                | DataType::DateTime(_)
                | DataType::IPv4 => DistinctValues::U64(DistinctHashSet::default()),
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
                | DataType::Enum16(_) => DistinctValues::I64(DistinctHashSet::default()),
                DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
                    DistinctValues::F64(DistinctHashSet::default())
                }
                DataType::String | DataType::FixedString(_) => {
                    DistinctValues::String(DistinctHashSet::default())
                }
                _ => DistinctValues::Generic(DistinctHashSet::default()),
            }
        } else {
            DistinctValues::Generic(DistinctHashSet::default())
        };
        Self {
            values,
            dense_unsigned: None,
            null: false,
        }
    }

    /** Insert every row of an argument block and return only the first occurrences. */
    pub(super) fn insert_block<const RETAIN: bool>(
        &mut self,
        args: &[Column],
        call: &AggregateCall,
        held: &mut Reservation,
    ) -> Result<Vec<u32>> {
        let rows = args.first().map_or(0, Column::len);
        if !RETAIN && call.arg_types == [DataType::UInt64] {
            if self.dense_unsigned.is_none()
                && rows >= 4096
                && (held.limit() == 0 || held.limit() >= 32 * 1024 * 1024)
                && matches!(&self.values, DistinctValues::U64(values) if values.is_empty())
                && (0..rows).step_by(rows.div_ceil(32)).all(|row| {
                    args[0]
                        .as_u64(row)
                        .is_some_and(|value| value < (1 << 24).min(rows as u64 * 256))
                })
            {
                self.dense_unsigned = Some(Box::new(crate::ops::parallel::DistinctKeys::new(
                    &call.arg_types,
                )));
            }
            if let Some(seen) = &mut self.dense_unsigned {
                if let Some((buffer, selection)) = args[0].buffer()
                    && let view = buffer.view()
                    && view.nulls.is_none()
                    && let ColumnView::UInt64(values) = view.values
                    && let Some(values) = selection.contiguous(values)
                {
                    seen.insert_unsigned_slice(values, held)?;
                } else {
                    for_each_u64(&args[0], |_, key| {
                        seen.insert_unsigned(key, held).map(|_| ())
                    })?;
                }
                return Ok(Vec::new());
            }
        }
        let mut retained = Vec::new();
        let argument = &args[0];
        let buffer = argument
            .buffer()
            .map(|(buffer, selection)| (buffer.view(), selection));
        let is_null = |row| {
            buffer.as_ref().map_or_else(
                || argument.is_null(row),
                |(view, selection)| view.is_null(selection.source_row(row)),
            )
        };
        let as_u64 = |row| {
            buffer.as_ref().map_or_else(
                || argument.as_u64(row),
                |(view, selection)| view.as_u64(selection.source_row(row)),
            )
        };
        let as_i64 = |row| {
            buffer.as_ref().map_or_else(
                || argument.as_i64(row),
                |(view, selection)| view.as_i64(selection.source_row(row)),
            )
        };
        let as_f64 = |row| {
            buffer.as_ref().map_or_else(
                || argument.as_f64(row),
                |(view, selection)| view.as_f64(selection.source_row(row)),
            )
        };
        let as_bytes = |row| {
            buffer.as_ref().map_or_else(
                || argument.as_bytes(row),
                |(view, selection)| view.as_bytes(selection.source_row(row)),
            )
        };
        match &mut self.values {
            DistinctValues::U64(values) => {
                for row in 0..rows {
                    let inserted = if is_null(row) {
                        !std::mem::replace(&mut self.null, true)
                    } else {
                        let key = as_u64(row).ok_or_else(|| {
                            Error::internal("an unsigned DISTINCT key has no integer value")
                        })?;
                        values.insert(key)
                    };
                    if inserted {
                        held.grow(size_of::<u64>() as u64)?;
                        if RETAIN {
                            retained.push(row as u32);
                        }
                    }
                }
            }
            DistinctValues::I64(values) => {
                if !RETAIN
                    && let Some((view, selection)) = &buffer
                    && view.nulls.is_none()
                {
                    macro_rules! ingest_signed_distinct {
                        ($slice:expr) => {{
                            if let Some(contiguous) = selection.contiguous($slice) {
                                if !contiguous.is_empty() {
                                    let (low, high) = contiguous.iter().fold(
                                        (i64::MAX, i64::MIN),
                                        |(lo, hi), &n| {
                                            let v = i64::from(n);
                                            (lo.min(v), hi.max(v))
                                        },
                                    );
                                    let span = (high as i128 - low as i128) as u128;
                                    if span <= 262_144 {
                                        let words = (span as usize >> 6) + 1;
                                        let mut bits = vec![0u64; words];
                                        for &n in contiguous {
                                            let off = (i64::from(n) - low) as usize;
                                            bits[off >> 6] |= 1u64 << (off & 63);
                                        }
                                        let mut added = 0u64;
                                        for (w_idx, mut word) in bits.into_iter().enumerate() {
                                            while word != 0 {
                                                let tz = word.trailing_zeros() as usize;
                                                let key = low + ((w_idx << 6) | tz) as i64;
                                                if values.insert(key) {
                                                    added += size_of::<i64>() as u64;
                                                }
                                                word &= word - 1;
                                            }
                                        }
                                        held.grow(added)?;
                                        return Ok(retained);
                                    }
                                    let mut cache_key = [0i64; 64];
                                    let mut cache_valid = [false; 64];
                                    let mut added = 0u64;
                                    for &n in contiguous {
                                        let key = i64::from(n);
                                        let slot = ((key as u64)
                                            .wrapping_mul(0x9e37_79b9_7f4a_7c15)
                                            >> 58) as usize;
                                        if cache_valid[slot] && cache_key[slot] == key {
                                            continue;
                                        }
                                        cache_key[slot] = key;
                                        cache_valid[slot] = true;
                                        if values.insert(key) {
                                            added += size_of::<i64>() as u64;
                                        }
                                    }
                                    held.grow(added)?;
                                }
                                return Ok(retained);
                            }
                        }};
                    }
                    match view.values {
                        ColumnView::Int8(s) => ingest_signed_distinct!(s),
                        ColumnView::Int16(s) => ingest_signed_distinct!(s),
                        ColumnView::Int32(s) => ingest_signed_distinct!(s),
                        ColumnView::Int64(s) => ingest_signed_distinct!(s),
                        _ => {}
                    }
                }
                for row in 0..rows {
                    let inserted = if is_null(row) {
                        !std::mem::replace(&mut self.null, true)
                    } else {
                        let key = as_i64(row).ok_or_else(|| {
                            Error::internal("a signed DISTINCT key has no integer value")
                        })?;
                        values.insert(key)
                    };
                    if inserted {
                        held.grow(size_of::<i64>() as u64)?;
                        if RETAIN {
                            retained.push(row as u32);
                        }
                    }
                }
            }
            DistinctValues::F64(values) => {
                if !RETAIN
                    && let Some((view, selection)) = &buffer
                    && view.nulls.is_none()
                    && let ColumnView::Float64(slice) = view.values
                    && let Some(contiguous) = selection.contiguous(slice)
                {
                    let mut cache_key = [0u64; 64];
                    let mut cache_valid = [false; 64];
                    let mut added = 0u64;
                    for &v in contiguous {
                        let bits = if v.is_nan() {
                            f64::NAN.to_bits()
                        } else {
                            v.to_bits()
                        };
                        let slot = (bits.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 58) as usize;
                        if cache_valid[slot] && cache_key[slot] == bits {
                            continue;
                        }
                        cache_key[slot] = bits;
                        cache_valid[slot] = true;
                        if values.insert(bits) {
                            added += size_of::<u64>() as u64;
                        }
                    }
                    held.grow(added)?;
                    return Ok(retained);
                }
                for row in 0..rows {
                    let inserted = if is_null(row) {
                        !std::mem::replace(&mut self.null, true)
                    } else {
                        let value = as_f64(row).ok_or_else(|| {
                            Error::internal("a float DISTINCT key has no numeric value")
                        })?;
                        values.insert(if value.is_nan() {
                            f64::NAN.to_bits()
                        } else {
                            value.to_bits()
                        })
                    };
                    if inserted {
                        held.grow(size_of::<u64>() as u64)?;
                        if RETAIN {
                            retained.push(row as u32);
                        }
                    }
                }
            }
            DistinctValues::String(values) => {
                if !RETAIN
                    && buffer
                        .as_ref()
                        .is_some_and(|(view, _)| view.nulls.is_none())
                {
                    let mut added = 0u64;
                    if argument
                        .map_string_cycles(|_, key| {
                            if !values.contains(key) {
                                added += (size_of::<Box<[u8]>>() + key.len()) as u64;
                                values.insert(key.into());
                            }
                            Ok(())
                        })?
                        .is_some()
                    {
                        if added != 0 {
                            held.grow(added)?;
                        }
                        return Ok(retained);
                    }
                }
                for row in 0..rows {
                    let inserted = if is_null(row) {
                        !std::mem::replace(&mut self.null, true)
                    } else {
                        let key = as_bytes(row)
                            .ok_or_else(|| Error::internal("a string DISTINCT key has no bytes"))?;
                        if values.contains(key) {
                            false
                        } else {
                            values.insert(key.into())
                        }
                    };
                    if inserted {
                        let bytes = as_bytes(row).unwrap_or_default().len();
                        held.grow((size_of::<Box<[u8]>>() + bytes) as u64)?;
                        if RETAIN {
                            retained.push(row as u32);
                        }
                    }
                }
            }
            DistinctValues::Generic(values) => {
                for row in 0..rows {
                    let key = args
                        .iter()
                        .enumerate()
                        .map(|(index, column)| {
                            crate::keys::column_key(
                                column,
                                row,
                                call.arg_collations
                                    .get(index)
                                    .copied()
                                    .unwrap_or(Collation::Binary),
                            )
                        })
                        .collect::<Vec<_>>();
                    let bytes = key.iter().map(BlockKey::bytes).sum::<u64>();
                    if values.insert(key) {
                        held.grow(bytes)?;
                        if RETAIN {
                            retained.push(row as u32);
                        }
                    }
                }
            }
        }
        Ok(retained)
    }

    /** Insert one row without constructing a tuple for primitive and string arguments. */
    pub(super) fn insert_row(
        &mut self,
        args: &[Column],
        row: usize,
        call: &AggregateCall,
        held: &mut Reservation,
    ) -> Result<bool> {
        let inserted = match &mut self.values {
            DistinctValues::U64(values) => {
                if args[0].is_null(row) {
                    !std::mem::replace(&mut self.null, true)
                } else {
                    values.insert(args[0].as_u64(row).ok_or_else(|| {
                        Error::internal("an unsigned DISTINCT key has no integer value")
                    })?)
                }
            }
            DistinctValues::I64(values) => {
                if args[0].is_null(row) {
                    !std::mem::replace(&mut self.null, true)
                } else {
                    values.insert(args[0].as_i64(row).ok_or_else(|| {
                        Error::internal("a signed DISTINCT key has no integer value")
                    })?)
                }
            }
            DistinctValues::F64(values) => {
                if args[0].is_null(row) {
                    !std::mem::replace(&mut self.null, true)
                } else {
                    let value = args[0].as_f64(row).ok_or_else(|| {
                        Error::internal("a float DISTINCT key has no numeric value")
                    })?;
                    values.insert(if value.is_nan() {
                        f64::NAN.to_bits()
                    } else {
                        value.to_bits()
                    })
                }
            }
            DistinctValues::String(values) => {
                if args[0].is_null(row) {
                    !std::mem::replace(&mut self.null, true)
                } else {
                    let key = args[0]
                        .as_bytes(row)
                        .ok_or_else(|| Error::internal("a string DISTINCT key has no bytes"))?;
                    if values.contains(key) {
                        false
                    } else {
                        values.insert(key.into())
                    }
                }
            }
            DistinctValues::Generic(values) => {
                let key = args
                    .iter()
                    .enumerate()
                    .map(|(index, column)| {
                        crate::keys::column_key(
                            column,
                            row,
                            call.arg_collations
                                .get(index)
                                .copied()
                                .unwrap_or(Collation::Binary),
                        )
                    })
                    .collect::<Vec<_>>();
                values.insert(key)
            }
        };
        if inserted {
            let bytes = match &self.values {
                DistinctValues::U64(_) => size_of::<u64>(),
                DistinctValues::I64(_) | DistinctValues::F64(_) => size_of::<u64>(),
                DistinctValues::String(_) => {
                    size_of::<Box<[u8]>>() + args[0].as_bytes(row).unwrap_or_default().len()
                }
                DistinctValues::Generic(_) => args
                    .iter()
                    .enumerate()
                    .map(|(index, column)| {
                        crate::keys::column_key(
                            column,
                            row,
                            call.arg_collations
                                .get(index)
                                .copied()
                                .unwrap_or(Collation::Binary),
                        )
                        .bytes()
                    })
                    .sum::<u64>() as usize,
            };
            held.grow(bytes as u64)?;
        }
        Ok(inserted)
    }

    /** Insert a key materialized by the compatibility row evaluator. */
    #[inline]
    pub(super) fn insert_key(&mut self, mut key: Vec<BlockKey>) -> bool {
        if matches!(self.values, DistinctValues::Generic(_)) {
            let DistinctValues::Generic(values) = &mut self.values else {
                unreachable!()
            };
            return values.insert(key);
        }
        let key = key.pop();
        match (&mut self.values, key) {
            (_, None) => false,
            (_, Some(BlockKey::Null | BlockKey::Value(Value::Null))) => {
                !std::mem::replace(&mut self.null, true)
            }
            (DistinctValues::U64(values), Some(BlockKey::Unsigned(key))) => values.insert(key),
            (DistinctValues::I64(values), Some(BlockKey::Signed(key))) => values.insert(key),
            (DistinctValues::F64(values), Some(BlockKey::Float(key))) => values.insert(key),
            (
                DistinctValues::String(values),
                Some(BlockKey::String(key) | BlockKey::SortKey(key)),
            ) => values.insert(key),
            (DistinctValues::U64(values), Some(BlockKey::Value(value))) => {
                value.as_u64().is_some_and(|key| values.insert(key))
            }
            (DistinctValues::I64(values), Some(BlockKey::Value(value))) => {
                value.as_i64().is_some_and(|key| values.insert(key))
            }
            (DistinctValues::F64(values), Some(BlockKey::Value(value))) => {
                value.as_f64().is_some_and(|value| {
                    values.insert(if value.is_nan() {
                        f64::NAN.to_bits()
                    } else {
                        value.to_bits()
                    })
                })
            }
            (DistinctValues::String(values), Some(BlockKey::Value(Value::String(key)))) => {
                values.insert(key)
            }
            _ => false,
        }
    }

    /** Count the non-NULL values of a typed set. */
    fn cardinality(&self) -> Option<usize> {
        Some(match &self.values {
            DistinctValues::U64(values) => match &self.dense_unsigned {
                Some(bitmap) => {
                    bitmap.unsigned_cardinality()
                        + values
                            .iter()
                            .filter(|&&key| !bitmap.contains_unsigned(key))
                            .count()
                }
                None => values.len(),
            },
            DistinctValues::F64(values) => values.len(),
            DistinctValues::I64(values) => values.len(),
            DistinctValues::String(values) => values.len(),
            DistinctValues::Generic(_) => return None,
        })
    }

    /** Move partial keys between sets; their reservations already cover the keys. */
    pub(in crate::ops) fn union_count(&mut self, from: Self) -> Result<()> {
        fn union<T: Eq + std::hash::Hash>(
            to: &mut DistinctHashSet<T>,
            mut from: DistinctHashSet<T>,
        ) {
            if from.len() > to.len() {
                std::mem::swap(to, &mut from);
            }
            to.extend(from);
        }
        if let Some(bitmap) = from.dense_unsigned {
            match &mut self.dense_unsigned {
                Some(to) => to.union_unsigned(*bitmap),
                None => self.dense_unsigned = Some(bitmap),
            }
        }
        match (&mut self.values, from.values) {
            (DistinctValues::U64(to), DistinctValues::U64(from))
            | (DistinctValues::F64(to), DistinctValues::F64(from)) => union(to, from),
            (DistinctValues::I64(to), DistinctValues::I64(from)) => union(to, from),
            (DistinctValues::String(to), DistinctValues::String(from)) => union(to, from),
            _ => return Err(Error::internal("DISTINCT count state types differ")),
        }
        self.null |= from.null;
        Ok(())
    }

    /**
     * Union another partial history and return only values new to this history. The caller
     * steps exactly those values into the nested accumulator instead of merging partial counts.
     */
    pub(crate) fn merge(&mut self, from: Self, held: &mut Reservation) -> Result<Vec<Vec<Value>>> {
        let mut added = Vec::new();
        match (&mut self.values, from.values) {
            (DistinctValues::U64(to), DistinctValues::U64(from)) => {
                for key in from {
                    if to.insert(key) {
                        held.grow(size_of::<u64>() as u64)?;
                        added.push(vec![Value::UInt64(key)]);
                    }
                }
            }
            (DistinctValues::I64(to), DistinctValues::I64(from)) => {
                for key in from {
                    if to.insert(key) {
                        held.grow(size_of::<i64>() as u64)?;
                        added.push(vec![Value::Int64(key)]);
                    }
                }
            }
            (DistinctValues::F64(to), DistinctValues::F64(from)) => {
                for key in from {
                    if to.insert(key) {
                        held.grow(size_of::<u64>() as u64)?;
                        added.push(vec![Value::Float64(f64::from_bits(key))]);
                    }
                }
            }
            (DistinctValues::String(to), DistinctValues::String(from)) => {
                for key in from {
                    held.grow((size_of::<Box<[u8]>>() + key.len()) as u64)?;
                    if to.insert(key.clone()) {
                        added.push(vec![Value::String(key)]);
                    } else {
                        held.shrink((size_of::<Box<[u8]>>() + key.len()) as u64);
                    }
                }
            }
            (DistinctValues::Generic(to), DistinctValues::Generic(from)) => {
                for key in from {
                    let bytes = key.iter().map(BlockKey::bytes).sum::<u64>();
                    if to.insert(key.clone()) {
                        held.grow(bytes)?;
                        added.push(key.into_iter().map(|key| key.value()).collect());
                    }
                }
            }
            _ => return Err(Error::internal("DISTINCT partial state types differ")),
        }
        if from.null && !self.null {
            self.null = true;
            added.push(vec![Value::Null]);
        }
        Ok(added)
    }
}

/** One buffered row for an aggregate call carrying `ORDER BY` or `WITHIN GROUP`. */
pub(crate) struct OrderedAggEntry {
    sort_keys: Vec<Value>,
    args: Vec<Value>,
    seq: u128,
}

/** Per-group buffer of rows awaiting sort before stepping into the accumulator. */
pub(crate) struct OrderedAggBuffer {
    entries: Vec<OrderedAggEntry>,
    bytes: usize,
}

/** Compare two evaluated sort-key tuples under `keys` (`ASC`/`DESC`, `NULLS FIRST`/`LAST`, collation). */
fn compare_value_sort_keys(
    left: &[Value],
    right: &[Value],
    keys: &[SortKey],
) -> std::cmp::Ordering {
    for ((a, b), key) in left.iter().zip(right).zip(keys) {
        let ord = key.order().compare(&key.ty, a, b);
        if !ord.is_eq() {
            return ord;
        }
    }
    std::cmp::Ordering::Equal
}

pub(crate) struct AggState {
    /** The call's accumulator; it only sees values that passed FILTER, ORDER BY, and DISTINCT. */
    pub(crate) acc: Box<dyn AggregateAccumulator>,
    /** What the accumulator held on the heap when last counted ([`AggregateAccumulator::heap_bytes`]). */
    pub(super) heap: usize,
    /** Seen argument tuples, present iff the call is `DISTINCT`. */
    pub(crate) seen: Option<DistinctSet>,
    /** Buffered rows for `ORDER BY` / `WITHIN GROUP (ORDER BY ...)`, sorted on finalization. */
    pub(crate) ordered: Option<OrderedAggBuffer>,
}

impl AggState {
    /**
     * A zero-step state for `call`, with a DISTINCT set and/or ordered buffer only when
     * the call requests them.
     */
    fn new(call: &AggregateCall) -> AggState {
        let acc = call.bound.kernel.new_accumulator();
        let heap = acc.heap_bytes();
        AggState {
            acc,
            heap,
            seen: if call.distinct {
                Some(DistinctSet::new(call))
            } else {
                None
            },
            ordered: (!call.order_by.is_empty()).then(|| OrderedAggBuffer {
                entries: Vec::new(),
                bytes: 0,
            }),
        }
    }

    /** Append one post-`FILTER` entry to the per-group ordered buffer, reserving its memory. */
    pub(in crate::ops) fn push_ordered(
        &mut self,
        sort_keys: Vec<Value>,
        args: Vec<Value>,
        seq: u128,
        held: &mut Reservation,
    ) -> Result<()> {
        let bytes = size_of::<OrderedAggEntry>()
            + row_bytes(&sort_keys) as usize
            + row_bytes(&args) as usize;
        held.grow(bytes as u64)?;
        let buf = self
            .ordered
            .as_mut()
            .expect("ordered aggregate state present");
        buf.bytes = buf.bytes.saturating_add(bytes);
        buf.entries.push(OrderedAggEntry {
            sort_keys,
            args,
            seq,
        });
        Ok(())
    }

    /** Sort and replay any buffered ordered inputs, apply optional `DISTINCT`, and finalize. */
    pub(super) fn finalize_call(
        &mut self,
        call: &AggregateCall,
        count_from_set: bool,
        ctx: &mut EvalCtx<'_>,
    ) -> Result<Value> {
        if let Some(mut buf) = self.ordered.take() {
            let mut held = Reservation::batched(ctx.rt.memory());
            buf.entries.sort_by(|a, b| {
                compare_value_sort_keys(&a.sort_keys, &b.sort_keys, &call.order_by)
                    .then_with(|| a.seq.cmp(&b.seq))
            });
            for (idx, entry) in buf.entries.into_iter().enumerate() {
                if idx % 1024 == 0 {
                    ctx.rt.check_deadline()?;
                }
                if let Some(seen) = self.seen.as_mut() {
                    let dkey: Vec<BlockKey> = entry
                        .args
                        .iter()
                        .enumerate()
                        .map(|(i, v)| {
                            BlockKey::Value(cell_key(
                                v,
                                call.arg_collations
                                    .get(i)
                                    .copied()
                                    .unwrap_or(Collation::Binary),
                            ))
                        })
                        .collect();
                    if !seen.insert_key(dkey) {
                        continue;
                    }
                    held.grow(row_bytes(&entry.args) + 32)?;
                }
                self.acc.step(&entry.args, ctx)?;
                self.track_heap(&mut held)?;
            }
            return self.acc.finalize(ctx);
        }
        let count = if count_from_set && is_distinct_count(call) {
            self.seen.as_ref().and_then(DistinctSet::cardinality)
        } else {
            None
        };
        match count {
            Some(count) => Ok(Value::UInt64(count as u64)),
            None => self.acc.finalize(ctx),
        }
    }

    /** The bytes the state's accumulator takes: itself, its heap, and any ordered buffer. */
    #[inline]
    pub(super) fn bytes(&self) -> usize {
        size_of_val(&*self.acc) + self.heap + self.ordered.as_ref().map_or(0, |o| o.bytes)
    }

    /** Reconcile the accumulator's current heap usage with the operator's memory reservation. */
    pub(in crate::ops) fn track_heap(&mut self, held: &mut Reservation) -> Result<()> {
        if !held.counts() {
            return Ok(());
        }
        let heap = self.acc.heap_bytes();
        if heap > self.heap {
            held.grow((heap - self.heap) as u64)?;
        } else {
            held.shrink((self.heap - heap) as u64);
        }
        self.heap = heap;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinct_set_insert_key_admits_first_wrapped_null_once() {
        let mut set = DistinctSet {
            values: DistinctValues::I64(DistinctHashSet::default()),
            dense_unsigned: None,
            null: false,
        };
        assert!(
            set.insert_key(vec![BlockKey::Value(Value::Null)]),
            "first NULL arriving via BlockKey::Value must be admitted"
        );
        assert!(
            !set.insert_key(vec![BlockKey::Value(Value::Null)]),
            "subsequent NULLs must be deduplicated"
        );
        assert!(
            !set.insert_key(vec![BlockKey::Null]),
            "BlockKey::Null shares the same NULL slot"
        );
    }
}
