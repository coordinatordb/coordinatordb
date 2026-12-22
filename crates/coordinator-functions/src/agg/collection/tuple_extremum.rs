/*! Grouped argMin and argMax over tuple keys. Retain only the winning value and key. */

use super::ArgExtremumKernel;
use coordinator_columns::{Column, ColumnView};
use coordinator_expr::{FnContext, GroupAggregate, TupleExtremum};
use coordinator_types::{
    Collation, DataType, Error, NullOrder, Result, TupleDef, Value, compare_bytes, compare_values,
    value_bytes,
};
use std::cmp::Ordering;
use std::sync::Arc;

pub(super) struct Groups {
    tuple: Arc<TupleDef>,
    key: DataType,
    value: DataType,
    nullable: bool,
    collation: Collation,
    nulls: NullOrder,
    wins: Ordering,
    best: Vec<Option<(Value, Value)>>,
    bytes: usize,
}

impl Groups {
    pub(super) fn new(kernel: &ArgExtremumKernel, tuple: Arc<TupleDef>) -> Self {
        Self {
            tuple,
            key: kernel.key.clone(),
            value: kernel.value.clone(),
            nullable: kernel.nullable,
            collation: kernel.collation,
            nulls: if kernel.max {
                NullOrder::Least
            } else {
                NullOrder::Greatest
            },
            wins: if kernel.max {
                Ordering::Greater
            } else {
                Ordering::Less
            },
            best: Vec::new(),
            bytes: 0,
        }
    }

    fn replace(&mut self, group: usize, value: Value, key: Value) {
        let heap = |v: &Value, k: &Value| value_bytes(v) + value_bytes(k) - 2 * size_of::<Value>();
        self.bytes += heap(&value, &key);
        if let Some((old_value, old_key)) = self.best[group].replace((value, key)) {
            self.bytes -= heap(&old_value, &old_key);
        }
    }

    fn wins(&self, group: usize, key: &Value) -> bool {
        self.best[group].as_ref().is_none_or(|(_, previous)| {
            compare_values(&self.key, key, previous, self.nulls, self.collation) == self.wins
        })
    }

    /** Borrow primitive fields while comparing. Complex and nullable values use
     * the same typed ordering as a stored tuple. */
    fn compare_field(
        &self,
        column: &Column,
        row: usize,
        ty: &DataType,
        previous: &Value,
    ) -> Result<Ordering> {
        if !ty.holds_null() {
            let order = match previous {
                Value::UInt64(n) => column.as_u64(row).map(|v| v.cmp(n)),
                Value::Int64(n) => column.as_i64(row).map(|v| v.cmp(n)),
                Value::Float64(n) => column.as_f64(row).and_then(|v| v.partial_cmp(n)),
                Value::String(bytes) if ty.base() == &DataType::String => column
                    .as_bytes(row)
                    .map(|v| compare_bytes(v, bytes, self.collation)),
                _ => None,
            };
            if let Some(order) = order {
                return Ok(order);
            }
        }
        Ok(compare_values(
            ty,
            &column.value(row)?,
            previous,
            self.nulls,
            self.collation,
        ))
    }
    /** A strict loss on the leading field decides the tuple. Ties and unordered
     * floats still follow the full typed comparison. */
    fn step_rows(
        &mut self,
        ids: &[u32],
        values: &Column,
        fields: &[Column],
        loses: impl Fn(usize, &Value) -> bool,
    ) -> Result<()> {
        for (row, &id) in ids.iter().enumerate() {
            let group = id as usize;
            let previous = self.best[group].as_ref();
            if let Some((_, Value::Tuple(previous))) = previous
                && previous.first().is_some_and(|value| loses(row, value))
            {
                continue;
            }
            if values.is_null(row) {
                continue;
            }
            if let Some((_, Value::Tuple(previous))) = previous {
                let mut order = Ordering::Equal;
                for ((column, ty), previous) in
                    fields.iter().zip(&self.tuple.elements).zip(previous)
                {
                    order = self.compare_field(column, row, ty, previous)?;
                    if !order.is_eq() {
                        break;
                    }
                }
                if order != self.wins {
                    continue;
                }
            }
            let key = fields
                .iter()
                .map(|field| field.value(row))
                .collect::<Result<Vec<_>>>()?;
            self.replace(
                group,
                values.value(row)?,
                Value::Tuple(key.into_boxed_slice()),
            );
        }
        Ok(())
    }
}

impl TupleExtremum for Groups {
    fn step_fields(&mut self, ids: &[u32], values: &Column, fields: &[Column]) -> Result<()> {
        let losing = self.wins.reverse();
        if let Some((buffer, selection)) = fields.first().and_then(Column::buffer) {
            let view = buffer.view();
            if view.nulls.is_none() {
                macro_rules! leading {
                    ($input:expr, $kind:ident, $convert:expr) => {
                        if let Some(input) = selection.contiguous($input) {
                            return self.step_rows(ids, values, fields, |row, previous| {
                                matches!(previous, Value::$kind(best) if $convert(input[row]).partial_cmp(best) == Some(losing))
                            });
                        }
                    };
                }
                match view.values {
                    ColumnView::Float64(v) => leading!(v, Float64, f64::from),
                    ColumnView::UInt64(v) => leading!(v, UInt64, u64::from),
                    ColumnView::UInt32(v) => leading!(v, UInt64, u64::from),
                    _ => {}
                }
            }
        }
        self.step_rows(ids, values, fields, |_, _| false)
    }
}

impl GroupAggregate for Groups {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn tuple_extremum(&mut self) -> Option<&mut dyn TupleExtremum> {
        Some(self)
    }
    fn groups(&self) -> usize {
        self.best.len()
    }
    fn add_groups(&mut self, count: usize) {
        self.best.resize_with(self.best.len() + count, || None);
    }

    fn step_groups_block(
        &mut self,
        ids: &[u32],
        args: &[Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        for (row, &id) in ids.iter().enumerate() {
            if args[0].is_null(row) || args[1].is_null(row) {
                continue;
            }
            let key = args[1].value(row)?;
            if self.wins(id as usize, &key) {
                self.replace(id as usize, args[0].value(row)?, key);
            }
        }
        Ok(())
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other
            .as_any()
            .downcast_ref::<Self>()
            .ok_or_else(|| Error::internal("tuple extremum group state types differ"))?;
        for &(from, to) in pairs {
            if let Some((value, key)) = &other.best[from as usize]
                && self.wins(to as usize, key)
            {
                self.replace(to as usize, value.clone(), key.clone());
            }
        }
        Ok(())
    }

    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        Ok(match &self.best[group] {
            Some((value, _)) => value.clone(),
            None if self.nullable => Value::Null,
            None => self.value.default_value(),
        })
    }

    fn heap_bytes(&self) -> usize {
        self.best.capacity() * size_of::<Option<(Value, Value)>>() + self.bytes
    }
}

#[derive(Clone, Copy)]
enum PairKeyKind {
    Unsigned,
    Signed,
    Float64,
}

impl PairKeyKind {
    fn of(ty: &DataType) -> Option<Self> {
        if ty.holds_null() {
            return None;
        }
        match ty.remove_low_cardinality() {
            DataType::Bool
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date
            | DataType::DateTime(_)
            | DataType::IPv4 => Some(Self::Unsigned),
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::Time
            | DataType::DateTime64(..)
            | DataType::Time64(_)
            | DataType::Interval(_) => Some(Self::Signed),
            DataType::Float64 => Some(Self::Float64),
            _ => None,
        }
    }
}

/** Short-string optimized value storage (up to 23 bytes inline without heap allocation). */
#[derive(Clone)]
enum CompactBytes {
    Inline { len: u8, buf: [u8; 23] },
    Heap(Box<[u8]>),
}

impl CompactBytes {
    const EMPTY: Self = Self::Inline {
        len: 0,
        buf: [0u8; 23],
    };

    #[inline]
    fn from_slice(bytes: &[u8]) -> Self {
        if bytes.len() <= 23 {
            let mut buf = [0u8; 23];
            buf[..bytes.len()].copy_from_slice(bytes);
            Self::Inline {
                len: bytes.len() as u8,
                buf,
            }
        } else {
            Self::Heap(Box::from(bytes))
        }
    }

    /** Overwrite in-place without zero-initializing 23 bytes or replacing inline slots. */
    #[inline(always)]
    fn assign_slice(&mut self, bytes: &[u8], heap: &mut usize) {
        if bytes.len() <= 23 {
            if let Self::Inline { len, buf } = self {
                *len = bytes.len() as u8;
                buf[..bytes.len()].copy_from_slice(bytes);
                return;
            }
            *heap -= self.extra_heap_bytes();
            let mut buf = [0u8; 23];
            buf[..bytes.len()].copy_from_slice(bytes);
            *self = Self::Inline {
                len: bytes.len() as u8,
                buf,
            };
        } else {
            *heap -= self.extra_heap_bytes();
            *heap += bytes.len();
            *self = Self::Heap(Box::from(bytes));
        }
    }

    #[inline]
    fn extra_heap_bytes(&self) -> usize {
        match self {
            Self::Inline { .. } => 0,
            Self::Heap(b) => b.len(),
        }
    }

    #[inline]
    fn to_value(&self) -> Value {
        match self {
            Self::Inline { len, buf } => Value::String(Box::from(&buf[..*len as usize])),
            Self::Heap(b) => Value::String(b.clone()),
        }
    }
}

enum CompactValues {
    Unsigned(Vec<u64>),
    Signed(Vec<i64>),
    Float64(Vec<f64>),
    Bytes {
        items: Vec<CompactBytes>,
        heap: usize,
    },
}

impl CompactValues {
    fn from_type(ty: &DataType) -> Option<Self> {
        if ty.holds_null() {
            return None;
        }
        match ty.remove_low_cardinality() {
            DataType::Bool
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Date
            | DataType::DateTime(_)
            | DataType::IPv4 => Some(Self::Unsigned(Vec::new())),
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Date32
            | DataType::Time
            | DataType::DateTime64(..)
            | DataType::Time64(_)
            | DataType::Interval(_) => Some(Self::Signed(Vec::new())),
            DataType::Float64 => Some(Self::Float64(Vec::new())),
            DataType::String => Some(Self::Bytes {
                items: Vec::new(),
                heap: 0,
            }),
            _ => None,
        }
    }

    fn grow(&mut self, count: usize) {
        match self {
            Self::Unsigned(v) => v.resize(v.len() + count, 0),
            Self::Signed(v) => v.resize(v.len() + count, 0),
            Self::Float64(v) => v.resize(v.len() + count, 0.0),
            Self::Bytes { items, .. } => items.resize(items.len() + count, CompactBytes::EMPTY),
        }
    }

    fn heap_bytes(&self) -> usize {
        match self {
            Self::Unsigned(v) => v.capacity() * size_of::<u64>(),
            Self::Signed(v) => v.capacity() * size_of::<i64>(),
            Self::Float64(v) => v.capacity() * size_of::<f64>(),
            Self::Bytes { items, heap } => items.capacity() * size_of::<CompactBytes>() + *heap,
        }
    }

    fn finalize_value(&self, group: usize) -> Value {
        match self {
            Self::Unsigned(v) => Value::UInt64(v[group]),
            Self::Signed(v) => Value::Int64(v[group]),
            Self::Float64(v) => Value::Float64(v[group]),
            Self::Bytes { items, .. } => items[group].to_value(),
        }
    }
}

#[inline]
fn encode_i64(v: i64) -> u64 {
    (v as u64) ^ (1u64 << 63)
}

#[inline]
fn encode_f64(v: f64, nan_least: bool) -> u64 {
    if v.is_nan() {
        return if nan_least { 0 } else { u64::MAX };
    }
    let bits = if v == 0.0 {
        0.0f64.to_bits()
    } else {
        v.to_bits()
    };
    if bits >> 63 != 0 {
        !bits
    } else {
        bits ^ (1u64 << 63)
    }
}

/** Borrow a column's values as an order-preserving `u64` key reader without allocation. */
enum FieldReader<'a> {
    U8(&'a [u8]),
    U16(&'a [u16]),
    U32(&'a [u32]),
    U64(&'a [u64]),
    I8(&'a [i8]),
    I16(&'a [i16]),
    I32(&'a [i32]),
    I64(&'a [i64]),
    F64(&'a [f64], bool),
    Fallback(&'a Column, PairKeyKind, bool),
}

impl<'a> FieldReader<'a> {
    fn new(col: &'a Column, kind: PairKeyKind, nan_least: bool) -> Self {
        if let Some((buf, sel)) = col.buffer() {
            let view = buf.view();
            if view.nulls.is_none() {
                match (kind, view.values) {
                    (PairKeyKind::Unsigned, ColumnView::UInt8(v)) => {
                        if let Some(s) = sel.contiguous(v) {
                            return Self::U8(s);
                        }
                    }
                    (PairKeyKind::Unsigned, ColumnView::UInt16(v)) => {
                        if let Some(s) = sel.contiguous(v) {
                            return Self::U16(s);
                        }
                    }
                    (PairKeyKind::Unsigned, ColumnView::UInt32(v)) => {
                        if let Some(s) = sel.contiguous(v) {
                            return Self::U32(s);
                        }
                    }
                    (PairKeyKind::Unsigned, ColumnView::UInt64(v)) => {
                        if let Some(s) = sel.contiguous(v) {
                            return Self::U64(s);
                        }
                    }
                    (PairKeyKind::Signed, ColumnView::Int8(v)) => {
                        if let Some(s) = sel.contiguous(v) {
                            return Self::I8(s);
                        }
                    }
                    (PairKeyKind::Signed, ColumnView::Int16(v)) => {
                        if let Some(s) = sel.contiguous(v) {
                            return Self::I16(s);
                        }
                    }
                    (PairKeyKind::Signed, ColumnView::Int32(v)) => {
                        if let Some(s) = sel.contiguous(v) {
                            return Self::I32(s);
                        }
                    }
                    (PairKeyKind::Signed, ColumnView::Int64(v)) => {
                        if let Some(s) = sel.contiguous(v) {
                            return Self::I64(s);
                        }
                    }
                    (PairKeyKind::Float64, ColumnView::Float64(v)) => {
                        if let Some(s) = sel.contiguous(v) {
                            return Self::F64(s, nan_least);
                        }
                    }
                    _ => {}
                }
            }
        }
        Self::Fallback(col, kind, nan_least)
    }

    #[inline(always)]
    fn read(&self, row: usize) -> u64 {
        match *self {
            Self::U8(s) => u64::from(s[row]),
            Self::U16(s) => u64::from(s[row]),
            Self::U32(s) => u64::from(s[row]),
            Self::U64(s) => s[row],
            Self::I8(s) => encode_i64(i64::from(s[row])),
            Self::I16(s) => encode_i64(i64::from(s[row])),
            Self::I32(s) => encode_i64(i64::from(s[row])),
            Self::I64(s) => encode_i64(s[row]),
            Self::F64(s, nan_least) => encode_f64(s[row], nan_least),
            Self::Fallback(col, kind, nan_least) => match kind {
                PairKeyKind::Unsigned => col.as_u64(row).unwrap_or(0),
                PairKeyKind::Signed => encode_i64(col.as_i64(row).unwrap_or(0)),
                PairKeyKind::Float64 => encode_f64(col.as_f64(row).unwrap_or(0.0), nan_least),
            },
        }
    }
}

/**
 * Zero-allocation grouped `argMin`/`argMax` over non-nullable 2-element primitive tuple
 * keys (`(ts, id)`, `(value, id)`, etc.) and primitive or short-string values.
 */
pub(super) struct CompactPairGroups {
    max: bool,
    key_kinds: [PairKeyKind; 2],
    value_type: DataType,
    has: Vec<u8>,
    keys: Vec<(u64, u64)>,
    values: CompactValues,
}

impl CompactPairGroups {
    pub(super) fn try_new(kernel: &ArgExtremumKernel, tuple: &TupleDef) -> Option<Self> {
        if kernel.nullable || kernel.collation != Collation::Binary || tuple.elements.len() != 2 {
            return None;
        }
        let k0 = PairKeyKind::of(&tuple.elements[0])?;
        let k1 = PairKeyKind::of(&tuple.elements[1])?;
        let values = CompactValues::from_type(&kernel.value)?;
        Some(Self {
            max: kernel.max,
            key_kinds: [k0, k1],
            value_type: kernel.value.clone(),
            has: Vec::new(),
            keys: Vec::new(),
            values,
        })
    }

    #[inline(always)]
    fn key_wins(&self, group: usize, candidate: (u64, u64)) -> bool {
        if self.has[group] == 0 {
            return true;
        }
        if self.max {
            candidate > self.keys[group]
        } else {
            candidate < self.keys[group]
        }
    }

    fn encode_tuple_value(&self, val: &Value) -> Result<(u64, u64)> {
        let Value::Tuple(items) = val else {
            return Err(Error::internal("compact tuple extremum expected tuple key"));
        };
        let enc = |v: &Value, kind: PairKeyKind| -> Result<u64> {
            match kind {
                PairKeyKind::Unsigned => v
                    .as_u64()
                    .ok_or_else(|| Error::internal("expected unsigned tuple key element")),
                PairKeyKind::Signed => v
                    .as_i64()
                    .map(encode_i64)
                    .ok_or_else(|| Error::internal("expected signed tuple key element")),
                PairKeyKind::Float64 => v
                    .as_f64()
                    .map(|f| encode_f64(f, self.max))
                    .ok_or_else(|| Error::internal("expected float64 tuple key element")),
            }
        };
        Ok((
            enc(&items[0], self.key_kinds[0])?,
            enc(&items[1], self.key_kinds[1])?,
        ))
    }

    fn write_value_row(&mut self, group: usize, val: &Value) -> Result<()> {
        match &mut self.values {
            CompactValues::Unsigned(dst) => {
                dst[group] = val
                    .as_u64()
                    .ok_or_else(|| Error::internal("expected unsigned argMin/argMax value"))?;
            }
            CompactValues::Signed(dst) => {
                dst[group] = val
                    .as_i64()
                    .ok_or_else(|| Error::internal("expected signed argMin/argMax value"))?;
            }
            CompactValues::Float64(dst) => {
                dst[group] = val
                    .as_f64()
                    .ok_or_else(|| Error::internal("expected float64 argMin/argMax value"))?;
            }
            CompactValues::Bytes { items, heap } => {
                let bytes = val
                    .as_bytes()
                    .ok_or_else(|| Error::internal("expected string argMin/argMax value"))?;
                let next = CompactBytes::from_slice(bytes);
                *heap += next.extra_heap_bytes();
                let old = std::mem::replace(&mut items[group], next);
                *heap -= old.extra_heap_bytes();
            }
        }
        Ok(())
    }
}

impl TupleExtremum for CompactPairGroups {
    fn step_fields(&mut self, ids: &[u32], values: &Column, fields: &[Column]) -> Result<()> {
        let r0 = FieldReader::new(&fields[0], self.key_kinds[0], self.max);
        let r1 = FieldReader::new(&fields[1], self.key_kinds[1], self.max);
        let is_max = self.max;
        let has = &mut self.has;
        let keys = &mut self.keys;
        match &mut self.values {
            CompactValues::Unsigned(dst) => {
                if let Some((buf, sel)) = values.buffer()
                    && buf.view().nulls.is_none()
                    && let ColumnView::UInt64(src) = buf.view().values
                    && let Some(src) = sel.contiguous(src)
                {
                    for (row, &id) in ids.iter().enumerate() {
                        let g = id as usize;
                        let cand = (r0.read(row), r1.read(row));
                        let wins = if has[g] == 0 {
                            true
                        } else if is_max {
                            cand > keys[g]
                        } else {
                            cand < keys[g]
                        };
                        if wins {
                            has[g] = 1;
                            keys[g] = cand;
                            dst[g] = src[row];
                        }
                    }
                    return Ok(());
                }
                for (row, &id) in ids.iter().enumerate() {
                    let g = id as usize;
                    let cand = (r0.read(row), r1.read(row));
                    let wins = if has[g] == 0 {
                        true
                    } else if is_max {
                        cand > keys[g]
                    } else {
                        cand < keys[g]
                    };
                    if wins {
                        has[g] = 1;
                        keys[g] = cand;
                        dst[g] = values.as_u64(row).unwrap_or(0);
                    }
                }
            }
            CompactValues::Signed(dst) => {
                for (row, &id) in ids.iter().enumerate() {
                    let g = id as usize;
                    let cand = (r0.read(row), r1.read(row));
                    let wins = if has[g] == 0 {
                        true
                    } else if is_max {
                        cand > keys[g]
                    } else {
                        cand < keys[g]
                    };
                    if wins {
                        has[g] = 1;
                        keys[g] = cand;
                        dst[g] = values.as_i64(row).unwrap_or(0);
                    }
                }
            }
            CompactValues::Float64(dst) => {
                if let Some((buf, sel)) = values.buffer()
                    && buf.view().nulls.is_none()
                    && let ColumnView::Float64(src) = buf.view().values
                    && let Some(src) = sel.contiguous(src)
                {
                    for (row, &id) in ids.iter().enumerate() {
                        let g = id as usize;
                        let cand = (r0.read(row), r1.read(row));
                        let wins = if has[g] == 0 {
                            true
                        } else if is_max {
                            cand > keys[g]
                        } else {
                            cand < keys[g]
                        };
                        if wins {
                            has[g] = 1;
                            keys[g] = cand;
                            dst[g] = src[row];
                        }
                    }
                    return Ok(());
                }
                for (row, &id) in ids.iter().enumerate() {
                    let g = id as usize;
                    let cand = (r0.read(row), r1.read(row));
                    let wins = if has[g] == 0 {
                        true
                    } else if is_max {
                        cand > keys[g]
                    } else {
                        cand < keys[g]
                    };
                    if wins {
                        has[g] = 1;
                        keys[g] = cand;
                        dst[g] = values.as_f64(row).unwrap_or(0.0);
                    }
                }
            }
            CompactValues::Bytes { items, heap } => {
                let read_str = values.string_reader();
                for (row, &id) in ids.iter().enumerate() {
                    let g = id as usize;
                    let cand = (r0.read(row), r1.read(row));
                    let wins = if has[g] == 0 {
                        true
                    } else if is_max {
                        cand > keys[g]
                    } else {
                        cand < keys[g]
                    };
                    if wins {
                        has[g] = 1;
                        keys[g] = cand;
                        let bytes = read_str(row).unwrap_or_default();
                        let next = CompactBytes::from_slice(bytes);
                        *heap += next.extra_heap_bytes();
                        let old = std::mem::replace(&mut items[g], next);
                        *heap -= old.extra_heap_bytes();
                    }
                }
            }
        }
        Ok(())
    }
}

impl GroupAggregate for CompactPairGroups {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn tuple_extremum(&mut self) -> Option<&mut dyn TupleExtremum> {
        Some(self)
    }

    fn groups(&self) -> usize {
        self.has.len()
    }

    fn add_groups(&mut self, count: usize) {
        self.has.resize(self.has.len() + count, 0);
        self.keys.resize(self.keys.len() + count, (0, 0));
        self.values.grow(count);
    }

    fn step_groups_block(
        &mut self,
        ids: &[u32],
        args: &[Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        for (row, &id) in ids.iter().enumerate() {
            if args[0].is_null(row) || args[1].is_null(row) {
                continue;
            }
            let cand = self.encode_tuple_value(&args[1].value(row)?)?;
            let g = id as usize;
            if self.key_wins(g, cand) {
                self.has[g] = 1;
                self.keys[g] = cand;
                self.write_value_row(g, &args[0].value(row)?)?;
            }
        }
        Ok(())
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other
            .as_any()
            .downcast_ref::<Self>()
            .ok_or_else(|| Error::internal("compact tuple extremum group state types differ"))?;
        let is_max = self.max;
        match (&mut self.values, &other.values) {
            (CompactValues::Unsigned(dst), CompactValues::Unsigned(src)) => {
                for &(from, to) in pairs {
                    let f = from as usize;
                    if other.has[f] == 0 {
                        continue;
                    }
                    let t = to as usize;
                    let cand = other.keys[f];
                    if self.has[t] == 0
                        || if is_max {
                            cand > self.keys[t]
                        } else {
                            cand < self.keys[t]
                        }
                    {
                        self.has[t] = 1;
                        self.keys[t] = cand;
                        dst[t] = src[f];
                    }
                }
            }
            (CompactValues::Signed(dst), CompactValues::Signed(src)) => {
                for &(from, to) in pairs {
                    let f = from as usize;
                    if other.has[f] == 0 {
                        continue;
                    }
                    let t = to as usize;
                    let cand = other.keys[f];
                    if self.has[t] == 0
                        || if is_max {
                            cand > self.keys[t]
                        } else {
                            cand < self.keys[t]
                        }
                    {
                        self.has[t] = 1;
                        self.keys[t] = cand;
                        dst[t] = src[f];
                    }
                }
            }
            (CompactValues::Float64(dst), CompactValues::Float64(src)) => {
                for &(from, to) in pairs {
                    let f = from as usize;
                    if other.has[f] == 0 {
                        continue;
                    }
                    let t = to as usize;
                    let cand = other.keys[f];
                    if self.has[t] == 0
                        || if is_max {
                            cand > self.keys[t]
                        } else {
                            cand < self.keys[t]
                        }
                    {
                        self.has[t] = 1;
                        self.keys[t] = cand;
                        dst[t] = src[f];
                    }
                }
            }
            (
                CompactValues::Bytes { items: dst, heap },
                CompactValues::Bytes { items: src, .. },
            ) => {
                for &(from, to) in pairs {
                    let f = from as usize;
                    if other.has[f] == 0 {
                        continue;
                    }
                    let t = to as usize;
                    let cand = other.keys[f];
                    if self.has[t] == 0
                        || if is_max {
                            cand > self.keys[t]
                        } else {
                            cand < self.keys[t]
                        }
                    {
                        self.has[t] = 1;
                        self.keys[t] = cand;
                        let next = src[f].clone();
                        *heap += next.extra_heap_bytes();
                        let old = std::mem::replace(&mut dst[t], next);
                        *heap -= old.extra_heap_bytes();
                    }
                }
            }
            _ => {
                return Err(Error::internal(
                    "compact tuple extremum value layouts differ",
                ));
            }
        }
        Ok(())
    }

    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        if self.has[group] == 0 {
            return Ok(self.value_type.default_value());
        }
        Ok(self.values.finalize_value(group))
    }

    fn heap_bytes(&self) -> usize {
        self.has.capacity()
            + self.keys.capacity() * size_of::<(u64, u64)>()
            + self.values.heap_bytes()
    }
}

/**
 * Zero-allocation grouped `argMin`/`argMax` over non-nullable scalar primitive keys
 * (`UInt8..64`, `Int8..64`, `Float64`, `Date`, `DateTime`, etc.) and primitive or short-string
 * values. Uses 17 bytes/group for numeric payloads instead of per-group boxed accumulators.
 */
pub(super) struct CompactScalarGroups {
    max: bool,
    key_kind: PairKeyKind,
    value_type: DataType,
    has: Vec<u8>,
    keys: Vec<u64>,
    values: CompactValues,
}

impl CompactScalarGroups {
    pub(super) fn try_new(kernel: &ArgExtremumKernel) -> Option<Self> {
        if kernel.nullable || kernel.collation != Collation::Binary {
            return None;
        }
        let key_kind = PairKeyKind::of(&kernel.key)?;
        let values = CompactValues::from_type(&kernel.value)?;
        Some(Self {
            max: kernel.max,
            key_kind,
            value_type: kernel.value.clone(),
            has: Vec::new(),
            keys: Vec::new(),
            values,
        })
    }
}

impl GroupAggregate for CompactScalarGroups {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn groups(&self) -> usize {
        self.has.len()
    }

    fn add_groups(&mut self, count: usize) {
        self.has.resize(self.has.len() + count, 0);
        self.keys.resize(self.keys.len() + count, 0);
        self.values.grow(count);
    }

    fn step_groups_block(
        &mut self,
        ids: &[u32],
        args: &[Column],
        _: &mut dyn FnContext,
    ) -> Result<()> {
        let values = &args[0];
        let key_col = &args[1];
        let kr = FieldReader::new(key_col, self.key_kind, self.max);
        let is_max = self.max;
        let has = &mut self.has;
        let keys = &mut self.keys;
        macro_rules! step_typed {
            ($dst:expr, $val_at:expr) => {
                match kr {
                    FieldReader::U64(ks) => {
                        if is_max {
                            for (row, &id) in ids.iter().enumerate() {
                                let g = id as usize;
                                let cand = ks[row];
                                if has[g] == 0 || cand > keys[g] {
                                    has[g] = 1;
                                    keys[g] = cand;
                                    $dst[g] = $val_at(row);
                                }
                            }
                        } else {
                            for (row, &id) in ids.iter().enumerate() {
                                let g = id as usize;
                                let cand = ks[row];
                                if has[g] == 0 || cand < keys[g] {
                                    has[g] = 1;
                                    keys[g] = cand;
                                    $dst[g] = $val_at(row);
                                }
                            }
                        }
                    }
                    FieldReader::U32(ks) => {
                        if is_max {
                            for (row, &id) in ids.iter().enumerate() {
                                let g = id as usize;
                                let cand = u64::from(ks[row]);
                                if has[g] == 0 || cand > keys[g] {
                                    has[g] = 1;
                                    keys[g] = cand;
                                    $dst[g] = $val_at(row);
                                }
                            }
                        } else {
                            for (row, &id) in ids.iter().enumerate() {
                                let g = id as usize;
                                let cand = u64::from(ks[row]);
                                if has[g] == 0 || cand < keys[g] {
                                    has[g] = 1;
                                    keys[g] = cand;
                                    $dst[g] = $val_at(row);
                                }
                            }
                        }
                    }
                    _ => {
                        for (row, &id) in ids.iter().enumerate() {
                            let g = id as usize;
                            let cand = kr.read(row);
                            if has[g] == 0
                                || if is_max {
                                    cand > keys[g]
                                } else {
                                    cand < keys[g]
                                }
                            {
                                has[g] = 1;
                                keys[g] = cand;
                                $dst[g] = $val_at(row);
                            }
                        }
                    }
                }
            };
        }
        match &mut self.values {
            CompactValues::Float64(dst) => {
                if let Some((buf, sel)) = values.buffer()
                    && buf.view().nulls.is_none()
                    && let ColumnView::Float64(src) = buf.view().values
                    && let Some(src) = sel.contiguous(src)
                {
                    step_typed!(dst, |row: usize| src[row]);
                    return Ok(());
                }
                step_typed!(dst, |row: usize| values.as_f64(row).unwrap_or(0.0));
            }
            CompactValues::Unsigned(dst) => {
                if let Some((buf, sel)) = values.buffer()
                    && buf.view().nulls.is_none()
                    && let ColumnView::UInt64(src) = buf.view().values
                    && let Some(src) = sel.contiguous(src)
                {
                    step_typed!(dst, |row: usize| src[row]);
                    return Ok(());
                }
                step_typed!(dst, |row: usize| values.as_u64(row).unwrap_or(0));
            }
            CompactValues::Signed(dst) => {
                if let Some((buf, sel)) = values.buffer()
                    && buf.view().nulls.is_none()
                    && let ColumnView::Int64(src) = buf.view().values
                    && let Some(src) = sel.contiguous(src)
                {
                    step_typed!(dst, |row: usize| src[row]);
                    return Ok(());
                }
                step_typed!(dst, |row: usize| values.as_i64(row).unwrap_or(0));
            }
            CompactValues::Bytes { items, heap } => {
                macro_rules! step_bytes {
                    ($read_slice:expr) => {
                        match kr {
                            FieldReader::U64(ks) => {
                                if is_max {
                                    for (row, &id) in ids.iter().enumerate() {
                                        let g = id as usize;
                                        let cand = ks[row];
                                        if has[g] == 0 || cand > keys[g] {
                                            has[g] = 1;
                                            keys[g] = cand;
                                            items[g].assign_slice($read_slice(row), heap);
                                        }
                                    }
                                } else {
                                    for (row, &id) in ids.iter().enumerate() {
                                        let g = id as usize;
                                        let cand = ks[row];
                                        if has[g] == 0 || cand < keys[g] {
                                            has[g] = 1;
                                            keys[g] = cand;
                                            items[g].assign_slice($read_slice(row), heap);
                                        }
                                    }
                                }
                            }
                            FieldReader::U32(ks) => {
                                if is_max {
                                    for (row, &id) in ids.iter().enumerate() {
                                        let g = id as usize;
                                        let cand = u64::from(ks[row]);
                                        if has[g] == 0 || cand > keys[g] {
                                            has[g] = 1;
                                            keys[g] = cand;
                                            items[g].assign_slice($read_slice(row), heap);
                                        }
                                    }
                                } else {
                                    for (row, &id) in ids.iter().enumerate() {
                                        let g = id as usize;
                                        let cand = u64::from(ks[row]);
                                        if has[g] == 0 || cand < keys[g] {
                                            has[g] = 1;
                                            keys[g] = cand;
                                            items[g].assign_slice($read_slice(row), heap);
                                        }
                                    }
                                }
                            }
                            _ => {
                                if is_max {
                                    for (row, &id) in ids.iter().enumerate() {
                                        let g = id as usize;
                                        let cand = kr.read(row);
                                        if has[g] == 0 || cand > keys[g] {
                                            has[g] = 1;
                                            keys[g] = cand;
                                            items[g].assign_slice($read_slice(row), heap);
                                        }
                                    }
                                } else {
                                    for (row, &id) in ids.iter().enumerate() {
                                        let g = id as usize;
                                        let cand = kr.read(row);
                                        if has[g] == 0 || cand < keys[g] {
                                            has[g] = 1;
                                            keys[g] = cand;
                                            items[g].assign_slice($read_slice(row), heap);
                                        }
                                    }
                                }
                            }
                        }
                    };
                }
                if let Some((buf, sel)) = values.buffer()
                    && buf.view().nulls.is_none()
                    && let ColumnView::Strings { ends, bytes } = buf.view().values
                {
                    step_bytes!(|row: usize| {
                        let srow = sel.source_row(row);
                        let start = if srow == 0 { 0 } else { ends.end(srow - 1) };
                        &bytes[start..ends.end(srow)]
                    });
                } else {
                    let read_str = values.string_reader();
                    step_bytes!(|row: usize| read_str(row).unwrap_or_default());
                }
            }
        }
        Ok(())
    }

    fn merge_from(&mut self, other: &dyn GroupAggregate, pairs: &[(u32, u32)]) -> Result<()> {
        let other = other
            .as_any()
            .downcast_ref::<Self>()
            .ok_or_else(|| Error::internal("compact scalar extremum group state types differ"))?;
        let is_max = self.max;
        macro_rules! merge_prim {
            ($dst:expr, $src:expr) => {
                for &(from, to) in pairs {
                    let f = from as usize;
                    if other.has[f] == 0 {
                        continue;
                    }
                    let t = to as usize;
                    let cand = other.keys[f];
                    if self.has[t] == 0
                        || if is_max {
                            cand > self.keys[t]
                        } else {
                            cand < self.keys[t]
                        }
                    {
                        self.has[t] = 1;
                        self.keys[t] = cand;
                        $dst[t] = $src[f];
                    }
                }
            };
        }
        match (&mut self.values, &other.values) {
            (CompactValues::Float64(dst), CompactValues::Float64(src)) => merge_prim!(dst, src),
            (CompactValues::Unsigned(dst), CompactValues::Unsigned(src)) => merge_prim!(dst, src),
            (CompactValues::Signed(dst), CompactValues::Signed(src)) => merge_prim!(dst, src),
            (
                CompactValues::Bytes { items: dst, heap },
                CompactValues::Bytes { items: src, .. },
            ) => {
                for &(from, to) in pairs {
                    let f = from as usize;
                    if other.has[f] == 0 {
                        continue;
                    }
                    let t = to as usize;
                    let cand = other.keys[f];
                    if self.has[t] == 0
                        || if is_max {
                            cand > self.keys[t]
                        } else {
                            cand < self.keys[t]
                        }
                    {
                        self.has[t] = 1;
                        self.keys[t] = cand;
                        let next = src[f].clone();
                        *heap += next.extra_heap_bytes();
                        let old = std::mem::replace(&mut dst[t], next);
                        *heap -= old.extra_heap_bytes();
                    }
                }
            }
            _ => {
                return Err(Error::internal(
                    "compact scalar extremum value layouts differ",
                ));
            }
        }
        Ok(())
    }

    fn finalize(&mut self, group: usize, _: &mut dyn FnContext) -> Result<Value> {
        if self.has[group] == 0 {
            return Ok(self.value_type.default_value());
        }
        Ok(self.values.finalize_value(group))
    }

    fn heap_bytes(&self) -> usize {
        self.has.capacity() + self.keys.capacity() * size_of::<u64>() + self.values.heap_bytes()
    }
}
