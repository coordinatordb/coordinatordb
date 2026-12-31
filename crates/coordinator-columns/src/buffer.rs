/*!
 * [`ColumnBuffer`]: the rows of one column held in memory in the column's own encoding
 * rather than as [`Value`]s, for an engine that buffers, sorts, and merges rows by
 * column.
 *
 * A [`Value`] takes 24 bytes, and a string one more allocation of its own; a buffer
 * keeps an `Int64` in 8 bytes and a string in its bytes and an 8-byte end, in two
 * allocations for the whole column. A granule of a buffer encodes to exactly the bytes
 * [`encode_streams`](crate::encode_streams) writes for the same values, and a granule
 * of streams reads into a buffer without a [`Value`] per row, so a merge moves rows from
 * files to files at the cost of copying their bytes.
 *
 * | Type | Held as |
 * |---|---|
 * | integers, floats, `Bool`, most `Decimal`, dates and times, `Enum`, `Interval` | native typed vectors (`Vec<u64>`, `Vec<i64>`, `Vec<f64>`, and the other physical widths) |
 * | `UUID`, `IPv6`, wide integers, `Float16`, `BFloat16`, `FixedString` | each row's fixed-width bytes, one after another |
 * | `String` | each row's bytes, with 32-bit ends promoted to 64-bit past 4 GiB |
 * | `Nullable(T)`, of a `T` above | a null map (a byte per row, 1 for NULL), and `T` as above with `T`'s default under each NULL |
 * | `LowCardinality(T)`, `LowCardinality(Nullable(T))`, of a `T` above | a typed dictionary plus `u8`/`u16`/`u32`/`u64` codes |
 * | `SimpleAggregateFunction(f, T)` | as `T` |
 * | every other type | [`Value`]s |
 */

use std::cmp::Ordering;
use std::collections::HashMap;

use coordinator_fileformat::leb128::{read_var_uint, write_var_uint};
use coordinator_fileformat::value_codec::{fixed_size, read_value, write_value};
use coordinator_types::{
    BitmapValue, Collation, DataType, Error, NullOrder, Result, Value, bf16_to_f32, compare_bytes,
    compare_values, f16_to_f64,
};

use crate::bytes::{pod_bytes, values_bytes};
use crate::{corrupt, low_cardinality, mismatch, streams, take};

#[derive(Debug, Clone)]
enum Offsets {
    U32(Vec<u32>),
    U64(Vec<u64>),
}

impl Default for Offsets {
    fn default() -> Self {
        Self::U32(Vec::new())
    }
}

impl Offsets {
    fn len(&self) -> usize {
        match self {
            Self::U32(values) => values.len(),
            Self::U64(values) => values.len(),
        }
    }

    fn end(&self, row: usize) -> usize {
        match self {
            Self::U32(values) => values[row] as usize,
            Self::U64(values) => values[row] as usize,
        }
    }

    fn last(&self) -> Option<usize> {
        self.len().checked_sub(1).map(|row| self.end(row))
    }

    fn push(&mut self, value: usize) {
        if let Self::U32(values) = self {
            if let Ok(value) = u32::try_from(value) {
                values.push(value);
                return;
            }
            let wide = values.iter().map(|&value| u64::from(value)).collect();
            *self = Self::U64(wide);
        }
        if let Self::U64(values) = self {
            values.push(value as u64);
        }
    }

    fn reserve(&mut self, additional: usize) {
        match self {
            Self::U32(values) => values.reserve(additional),
            Self::U64(values) => values.reserve(additional),
        }
    }

    fn truncate(&mut self, rows: usize) {
        match self {
            Self::U32(values) => values.truncate(rows),
            Self::U64(values) => values.truncate(rows),
        }
    }

    fn shrink_to_fit(&mut self) {
        match self {
            Self::U32(values) => values.shrink_to_fit(),
            Self::U64(values) => values.shrink_to_fit(),
        }
    }

    fn allocated_bytes(&self) -> u64 {
        match self {
            Self::U32(values) => pod_bytes(values.len() as u64, 4),
            Self::U64(values) => pod_bytes(values.len() as u64, 8),
        }
    }

    fn view(&self) -> OffsetsView<'_> {
        match self {
            Self::U32(values) => OffsetsView::U32(values),
            Self::U64(values) => OffsetsView::U64(values),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub enum OffsetsView<'a> {
    U32(&'a [u32]),
    U64(&'a [u64]),
}

impl OffsetsView<'_> {
    pub fn len(&self) -> usize {
        match self {
            Self::U32(values) => values.len(),
            Self::U64(values) => values.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn end(&self, row: usize) -> usize {
        match self {
            Self::U32(values) => values[row] as usize,
            Self::U64(values) => values[row] as usize,
        }
    }
}

#[derive(Debug, Clone)]
enum Codes {
    U8(Vec<u8>),
    U16(Vec<u16>),
    U32(Vec<u32>),
    U64(Vec<u64>),
}

impl Codes {
    fn new() -> Self {
        Self::U8(Vec::new())
    }

    fn len(&self) -> usize {
        match self {
            Self::U8(values) => values.len(),
            Self::U16(values) => values.len(),
            Self::U32(values) => values.len(),
            Self::U64(values) => values.len(),
        }
    }

    fn get(&self, row: usize) -> usize {
        match self {
            Self::U8(values) => values[row] as usize,
            Self::U16(values) => values[row] as usize,
            Self::U32(values) => values[row] as usize,
            Self::U64(values) => values[row] as usize,
        }
    }

    fn push(&mut self, code: usize) {
        match self {
            Self::U8(values) if code <= u8::MAX as usize => values.push(code as u8),
            Self::U16(values) if code <= u16::MAX as usize => values.push(code as u16),
            Self::U32(values) if code <= u32::MAX as usize => values.push(code as u32),
            Self::U64(values) => values.push(code as u64),
            Self::U8(values) => {
                if code <= u16::MAX as usize {
                    let mut wide = Vec::with_capacity(values.len() + 1);
                    wide.extend(values.iter().map(|&c| c as u16));
                    wide.push(code as u16);
                    *self = Self::U16(wide);
                } else if code <= u32::MAX as usize {
                    let mut wide = Vec::with_capacity(values.len() + 1);
                    wide.extend(values.iter().map(|&c| c as u32));
                    wide.push(code as u32);
                    *self = Self::U32(wide);
                } else {
                    let mut wide = Vec::with_capacity(values.len() + 1);
                    wide.extend(values.iter().map(|&c| c as u64));
                    wide.push(code as u64);
                    *self = Self::U64(wide);
                }
            }
            Self::U16(values) => {
                if code <= u32::MAX as usize {
                    let mut wide = Vec::with_capacity(values.len() + 1);
                    wide.extend(values.iter().map(|&c| c as u32));
                    wide.push(code as u32);
                    *self = Self::U32(wide);
                } else {
                    let mut wide = Vec::with_capacity(values.len() + 1);
                    wide.extend(values.iter().map(|&c| c as u64));
                    wide.push(code as u64);
                    *self = Self::U64(wide);
                }
            }
            Self::U32(values) => {
                let mut wide = Vec::with_capacity(values.len() + 1);
                wide.extend(values.iter().map(|&c| c as u64));
                wide.push(code as u64);
                *self = Self::U64(wide);
            }
        }
    }

    fn truncate(&mut self, rows: usize) {
        match self {
            Self::U8(values) => values.truncate(rows),
            Self::U16(values) => values.truncate(rows),
            Self::U32(values) => values.truncate(rows),
            Self::U64(values) => values.truncate(rows),
        }
    }

    fn reserve(&mut self, rows: usize) {
        match self {
            Self::U8(values) => values.reserve(rows),
            Self::U16(values) => values.reserve(rows),
            Self::U32(values) => values.reserve(rows),
            Self::U64(values) => values.reserve(rows),
        }
    }

    fn bytes(&self) -> usize {
        match self {
            Self::U8(values) => values.capacity(),
            Self::U16(values) => values.capacity() * 2,
            Self::U32(values) => values.capacity() * 4,
            Self::U64(values) => values.capacity() * 8,
        }
    }

    fn shrink_to_fit(&mut self) {
        match self {
            Self::U8(values) => values.shrink_to_fit(),
            Self::U16(values) => values.shrink_to_fit(),
            Self::U32(values) => values.shrink_to_fit(),
            Self::U64(values) => values.shrink_to_fit(),
        }
    }
}

/** Borrowed dictionary codes of a `LowCardinality` buffer. */
#[derive(Debug, Clone, Copy)]
pub enum CodesView<'a> {
    U8(&'a [u8]),
    U16(&'a [u16]),
    U32(&'a [u32]),
    U64(&'a [u64]),
}

impl CodesView<'_> {
    pub fn get(&self, row: usize) -> usize {
        match self {
            Self::U8(values) => values[row] as usize,
            Self::U16(values) => values[row] as usize,
            Self::U32(values) => values[row] as usize,
            Self::U64(values) => values[row] as usize,
        }
    }
}

/** How a [`ColumnBuffer`] holds its rows. */
#[derive(Debug, Clone)]
enum Data {
    UInt8(Vec<u8>),
    UInt16(Vec<u16>),
    UInt32(Vec<u32>),
    UInt64(Vec<u64>),
    Int8(Vec<i8>),
    Int16(Vec<i16>),
    Int32(Vec<i32>),
    Int64(Vec<i64>),
    UInt128(Vec<u128>),
    Int128(Vec<i128>),
    Float32(Vec<f32>),
    Float64(Vec<f64>),
    /** A scalar with a non-native or variable-width logical representation. */
    Fixed {
        ty: DataType,
        width: usize,
        default: Box<[u8]>,
        bytes: Vec<u8>,
    },
    Strings {
        ends: Offsets,
        bytes: Vec<u8>,
    },
    /** Flat portable 64-bit Roaring payloads (empty bitmap = 0 bytes), copied verbatim on merge/wire. */
    Bitmaps {
        ends: Offsets,
        bytes: Vec<u8>,
    },
    Nullable {
        nulls: Vec<u8>,
        inner: Box<Data>,
    },
    Dictionary {
        keys: Box<Data>,
        index: DictionaryIndex,
        codes: Codes,
        nullable: bool,
    },
    Values(Vec<Value>),
}

/** Byte-identical dictionary keys share a code. Slot zero of nullable dictionaries is reserved. */
#[derive(Debug, Clone, Default)]
struct DictionaryIndex {
    slots: HashMap<Box<[u8]>, usize>,
    bytes: usize,
}

impl DictionaryIndex {
    fn find(&mut self, keys: &Data, nullable: bool, bytes: &[u8]) -> Option<usize> {
        if self.slots.is_empty() {
            for code in usize::from(nullable)..keys.len() {
                self.insert(keys.bytes_of(code), code);
            }
        }
        self.slots.get(bytes).copied()
    }

    fn insert(&mut self, bytes: &[u8], code: usize) {
        if self.slots.insert(bytes.into(), code).is_none() {
            self.bytes += bytes.len();
        }
    }
}

macro_rules! with_numeric {
    ($data:expr, $values:ident, $body:expr, $fallback:expr) => {
        match $data {
            Data::UInt8($values) => $body,
            Data::UInt16($values) => $body,
            Data::UInt32($values) => $body,
            Data::UInt64($values) => $body,
            Data::Int8($values) => $body,
            Data::Int16($values) => $body,
            Data::Int32($values) => $body,
            Data::Int64($values) => $body,
            Data::UInt128($values) => $body,
            Data::Int128($values) => $body,
            Data::Float32($values) => $body,
            Data::Float64($values) => $body,
            _ => $fallback,
        }
    };
}

#[derive(Debug, Clone)]
pub enum ColumnView<'a> {
    UInt8(&'a [u8]),
    UInt16(&'a [u16]),
    UInt32(&'a [u32]),
    UInt64(&'a [u64]),
    Int8(&'a [i8]),
    Int16(&'a [i16]),
    Int32(&'a [i32]),
    Int64(&'a [i64]),
    UInt128(&'a [u128]),
    Int128(&'a [i128]),
    Float32(&'a [f32]),
    Float64(&'a [f64]),
    Fixed {
        ty: &'a DataType,
        width: usize,
        bytes: &'a [u8],
    },
    Strings {
        ends: OffsetsView<'a>,
        bytes: &'a [u8],
    },
    Bitmaps {
        ends: OffsetsView<'a>,
        bytes: &'a [u8],
    },
    Dictionary {
        keys: Box<ColumnView<'a>>,
        codes: CodesView<'a>,
        nullable: bool,
    },
    Values(&'a [Value]),
}

/** A borrowed view together with the null map shared by its variants. */
#[derive(Debug, Clone)]
pub struct ColumnViewWithNulls<'a> {
    pub values: ColumnView<'a>,
    pub nulls: Option<&'a [u8]>,
}

impl<'a> ColumnView<'a> {
    pub fn as_u64(&self, row: usize) -> Option<u64> {
        match self {
            Self::UInt8(values) => Some(values[row] as u64),
            Self::UInt16(values) => Some(values[row] as u64),
            Self::UInt32(values) => Some(values[row] as u64),
            Self::UInt64(values) => Some(values[row]),
            Self::Int8(values) => Some(values[row] as u64),
            Self::Int16(values) => Some(values[row] as u64),
            Self::Int32(values) => Some(values[row] as u64),
            Self::Int64(values) => Some(values[row] as u64),
            Self::Float32(values) => Some(values[row].to_bits() as u64),
            Self::Float64(values) => Some(values[row].to_bits()),
            Self::Fixed { width, bytes, .. } if *width <= 8 => {
                let mut wide = [0u8; 8];
                let row = &bytes[row * *width..(row + 1) * *width];
                wide[..row.len()].copy_from_slice(row);
                Some(u64::from_le_bytes(wide))
            }
            Self::Dictionary { keys, codes, .. } => keys.as_u64(codes.get(row)),
            _ => None,
        }
    }

    pub fn as_i64(&self, row: usize) -> Option<i64> {
        match self {
            Self::Int8(values) => Some(values[row] as i64),
            Self::Int16(values) => Some(values[row] as i64),
            Self::Int32(values) => Some(values[row] as i64),
            Self::Int64(values) => Some(values[row]),
            Self::UInt8(values) => Some(values[row] as i64),
            Self::UInt16(values) => Some(values[row] as i64),
            Self::UInt32(values) => Some(values[row] as i64),
            Self::UInt64(values) => Some(values[row] as i64),
            Self::Fixed { width, .. } => {
                let value = self.as_u64(row)? as i64;
                let shift = 64 - 8 * *width as u32;
                Some((value << shift) >> shift)
            }
            Self::Dictionary { keys, codes, .. } => keys.as_i64(codes.get(row)),
            _ => None,
        }
    }

    pub fn as_f64(&self, row: usize) -> Option<f64> {
        match self {
            Self::Float32(values) => Some(values[row] as f64),
            Self::Float64(values) => Some(values[row]),
            Self::Fixed {
                ty: DataType::Float16,
                bytes,
                ..
            } => {
                let bits = u16::from_le_bytes(bytes[row * 2..row * 2 + 2].try_into().ok()?);
                Some(f16_to_f64(bits))
            }
            Self::Fixed {
                ty: DataType::BFloat16,
                bytes,
                ..
            } => {
                let bits = u16::from_le_bytes(bytes[row * 2..row * 2 + 2].try_into().ok()?);
                Some(bf16_to_f32(bits) as f64)
            }
            Self::Dictionary { keys, codes, .. } => keys.as_f64(codes.get(row)),
            _ => None,
        }
    }

    pub fn as_bytes(&self, row: usize) -> Option<&'a [u8]> {
        match self {
            Self::Strings { ends, bytes } | Self::Bitmaps { ends, bytes } => {
                let start = if row == 0 { 0 } else { ends.end(row - 1) };
                Some(&bytes[start..ends.end(row)])
            }
            Self::Fixed { width, bytes, .. } => Some(&bytes[row * *width..(row + 1) * *width]),
            Self::UInt8(values) => Some(bytes_of(values, row)),
            Self::UInt16(values) => Some(bytes_of(values, row)),
            Self::UInt32(values) => Some(bytes_of(values, row)),
            Self::UInt64(values) => Some(bytes_of(values, row)),
            Self::Int8(values) => Some(bytes_of(values, row)),
            Self::Int16(values) => Some(bytes_of(values, row)),
            Self::Int32(values) => Some(bytes_of(values, row)),
            Self::Int64(values) => Some(bytes_of(values, row)),
            Self::UInt128(values) => Some(bytes_of(values, row)),
            Self::Int128(values) => Some(bytes_of(values, row)),
            Self::Float32(values) => Some(bytes_of(values, row)),
            Self::Float64(values) => Some(bytes_of(values, row)),
            Self::Dictionary { keys, codes, .. } => keys.as_bytes(codes.get(row)),
            Self::Values(_) => None,
        }
    }
}

impl<'a> ColumnViewWithNulls<'a> {
    pub fn is_null(&self, row: usize) -> bool {
        self.nulls.is_some_and(|nulls| nulls[row] != 0)
            || matches!(&self.values, ColumnView::Values(values) if values[row].is_null())
            || matches!(&self.values, ColumnView::Dictionary { codes, nullable: true, .. } if codes.get(row) == 0)
    }

    pub fn as_u64(&self, row: usize) -> Option<u64> {
        self.values.as_u64(row)
    }

    pub fn as_i64(&self, row: usize) -> Option<i64> {
        self.values.as_i64(row)
    }

    pub fn as_f64(&self, row: usize) -> Option<f64> {
        self.values.as_f64(row)
    }

    pub fn as_bytes(&self, row: usize) -> Option<&'a [u8]> {
        self.values.as_bytes(row)
    }
}

fn bytes_of<T: bytemuck::NoUninit>(values: &[T], row: usize) -> &[u8] {
    const {
        assert!(cfg!(target_endian = "little"));
    }
    bytemuck::bytes_of(&values[row])
}

fn width_of<T>(_: &[T]) -> usize {
    std::mem::size_of::<T>()
}

fn append_native<T: bytemuck::Pod>(values: &mut Vec<T>, bytes: &[u8]) {
    const {
        assert!(cfg!(target_endian = "little"));
    }
    let width = size_of::<T>();
    assert!(bytes.len().is_multiple_of(width));
    let rows = bytes.len() / width;
    let start = values.len();
    values.reserve(rows);
    // SAFETY: Pod accepts every bit pattern. The copy initializes exactly the new
    // elements, including when the on-disk source starts at an unaligned offset.
    unsafe {
        std::ptr::copy_nonoverlapping(
            bytes.as_ptr(),
            values.as_mut_ptr().add(start).cast::<u8>(),
            bytes.len(),
        );
        values.set_len(start + rows);
    }
}

/** Identical sequences of byte strings within a decoded granule. */
#[derive(Clone, Copy, Debug)]
pub struct StringCycle {
    pub start: usize,
    pub period: usize,
    pub end: usize,
}

/**
 * The rows of one column of type `ty`, held in the column's own encoding (see the
 * [module documentation](self)): what an engine buffers for a part it is about to
 * write, sorts by its key, and merges row by row.
 *
 * Rows go in by value ([`push`](ColumnBuffer::push)), by copy from a buffer of the same
 * type ([`push_from`](ColumnBuffer::push_from)), or a granule at a time from a column's
 * streams ([`read_streams`](ColumnBuffer::read_streams)); they come out as streams
 * ([`encode_streams`](ColumnBuffer::encode_streams)) in any order, so a sort only
 * permutes row numbers, or as a [`Value`] ([`value`](ColumnBuffer::value)).
 *
 * A buffer holds at most `u32::MAX` rows: rows are named by `u32`.
 *
 * # Examples
 *
 * ```
 * use coordinator_columns::{encode_streams, ColumnBuffer};
 * use coordinator_types::{DataType, NullOrder, Value};
 *
 * # fn main() -> coordinator_types::Result<()> {
 * let ty = DataType::from_name("Nullable(String)").unwrap();
 * let mut column = ColumnBuffer::new(&ty);
 * column.push(Value::string("b"))?;
 * column.push(Value::Null)?;
 * column.push(Value::string("a"))?;
 *
 * // Sort the rows: NULL last.
 * let mut order = vec![0u32, 1, 2];
 * order.sort_by(|&x, &y| column.compare_at(x as usize, &column, y as usize, NullOrder::Greatest));
 * assert_eq!(order, [2, 0, 1]);
 *
 * // The granule's bytes are those of the values in that order.
 * let mut outs = [Vec::new(), Vec::new()];
 * column.encode_streams(&order, &mut outs)?;
 * let mut want = [Vec::new(), Vec::new()];
 * encode_streams(&ty, &[Value::string("a"), Value::string("b"), Value::Null], &mut want)?;
 * assert_eq!(outs, want);
 *
 * let mut back = ColumnBuffer::new(&ty);
 * back.read_streams(3, &mut [&outs[0][..], &outs[1][..]])?;
 * assert_eq!(back.value(2)?, Value::Null);
 * # Ok(())
 * # }
 * ```
 */
#[derive(Debug, Clone)]
pub struct ColumnBuffer {
    cycles: Vec<StringCycle>,
    ty: DataType,
    data: Data,
    /** The type is `LowCardinality`: a granule is its dictionary and each row's slot in it. */
    low_cardinality: bool,
}

impl Data {
    /** The rows of `ty` held as bytes: `String`, or a scalar of a fixed width. */
    fn plain(ty: &DataType) -> Option<Data> {
        if matches!(ty, DataType::String) {
            return Some(Data::Strings {
                ends: Offsets::default(),
                bytes: Vec::new(),
            });
        }
        if matches!(ty, DataType::Bitmap) {
            return Some(Data::Bitmaps {
                ends: Offsets::default(),
                bytes: Vec::new(),
            });
        }
        // `fixed_size` also fixes the size of types that are not one run of `RowBinary`
        // values in a `Native` column: tuples and points split into a stream per element,
        // `LowCardinality` is a dictionary, and `Nothing` writes a placeholder byte.
        if matches!(
            ty,
            DataType::Nothing
                | DataType::Tuple(_)
                | DataType::Geo(_)
                | DataType::LowCardinality(_)
                | DataType::SimpleAggregateFunction(_)
        ) {
            return None;
        }
        let width = fixed_size(ty).filter(|&width| width > 0)?;
        let typed = if cfg!(target_endian = "big") {
            let mut default = Vec::with_capacity(width);
            write_value(ty, &ty.default_value(), &mut default).ok()?;
            Data::Fixed {
                ty: ty.clone(),
                width,
                default: default.into(),
                bytes: Vec::new(),
            }
        } else {
            match ty {
                DataType::Bool | DataType::UInt8 => Data::UInt8(Vec::new()),
                DataType::UInt16 | DataType::Date => Data::UInt16(Vec::new()),
                DataType::UInt32 | DataType::DateTime(_) | DataType::IPv4 => {
                    Data::UInt32(Vec::new())
                }
                DataType::UInt64 => Data::UInt64(Vec::new()),
                DataType::Int8 | DataType::Enum8(_) => Data::Int8(Vec::new()),
                DataType::Int16 | DataType::Enum16(_) => Data::Int16(Vec::new()),
                DataType::Int32 | DataType::Date32 | DataType::Time => Data::Int32(Vec::new()),
                DataType::Int64
                | DataType::DateTime64(..)
                | DataType::Time64(_)
                | DataType::Interval(_) => Data::Int64(Vec::new()),
                DataType::UInt128 => Data::UInt128(Vec::new()),
                DataType::Int128 => Data::Int128(Vec::new()),
                DataType::Float32 => Data::Float32(Vec::new()),
                DataType::Float64 => Data::Float64(Vec::new()),
                DataType::Decimal { precision, .. } if *precision <= 9 => Data::Int32(Vec::new()),
                DataType::Decimal { precision, .. } if *precision <= 18 => Data::Int64(Vec::new()),
                DataType::Decimal { precision, .. } if *precision <= 38 => Data::Int128(Vec::new()),
                _ => {
                    let mut default = Vec::with_capacity(width);
                    write_value(ty, &ty.default_value(), &mut default).ok()?;
                    Data::Fixed {
                        ty: ty.clone(),
                        width,
                        default: default.into(),
                        bytes: Vec::new(),
                    }
                }
            }
        };
        Some(typed)
    }

    /** The rows of `ty` held as bytes, `Nullable` of a plain type included. */
    fn typed(ty: &DataType) -> Option<Data> {
        match ty {
            DataType::Nullable(inner) => Some(Data::Nullable {
                nulls: Vec::new(),
                inner: Box::new(Data::plain(inner)?),
            }),
            ty => Data::plain(ty),
        }
    }

    fn len(&self) -> usize {
        with_numeric!(
            self,
            values,
            values.len(),
            match self {
                Data::Fixed { width, bytes, .. } => bytes.len().checked_div(*width).unwrap_or(0),
                Data::Strings { ends, .. } | Data::Bitmaps { ends, .. } => ends.len(),
                Data::Nullable { nulls, .. } => nulls.len(),
                Data::Dictionary { codes, .. } => codes.len(),
                Data::Values(values) => values.len(),
                _ => unreachable!(),
            }
        )
    }

    /** The accounted bytes for these rows of `ty` (see [`crate::bytes`]). */
    fn allocated_bytes(&self, ty: &DataType) -> u64 {
        match self {
            // Account for `FixedString` bytes as an array of 1-byte elements.
            Data::Fixed {
                ty: DataType::FixedString(_),
                bytes,
                ..
            } => pod_bytes(bytes.len() as u64, 1),
            Data::Fixed { width, bytes, .. } => {
                pod_bytes((bytes.len() / width) as u64, *width as u64)
            }
            Data::Strings { ends, bytes } | Data::Bitmaps { ends, bytes } => {
                pod_bytes(bytes.len() as u64, 1) + ends.allocated_bytes()
            }
            Data::Nullable { nulls, inner } => {
                pod_bytes(nulls.len() as u64, 1) + inner.allocated_bytes(nullable_inner(ty))
            }
            Data::Dictionary {
                keys, codes, index, ..
            } => {
                keys.allocated_bytes(ty)
                    + (codes.bytes()
                        + index.bytes
                        + index.slots.capacity() * size_of::<(Box<[u8]>, usize)>())
                        as u64
            }
            Data::Values(values) => {
                if let DataType::Array(element) = ty
                    && let Some(bytes) = crate::bytes::primitive_array_bytes(
                        element,
                        values.iter(),
                        values.len() as u64,
                    )
                {
                    return bytes;
                }
                values_bytes(ty, &values.iter().collect::<Vec<_>>())
            }
            Data::UInt8(_)
            | Data::UInt16(_)
            | Data::UInt32(_)
            | Data::UInt64(_)
            | Data::Int8(_)
            | Data::Int16(_)
            | Data::Int32(_)
            | Data::Int64(_)
            | Data::UInt128(_)
            | Data::Int128(_)
            | Data::Float32(_)
            | Data::Float64(_) => with_numeric!(
                self,
                values,
                { pod_bytes(values.len() as u64, width_of(values) as u64) },
                unreachable!()
            ),
        }
    }

    /** Free the memory held past the rows. */
    fn shrink_to_fit(&mut self) {
        match self {
            Data::Fixed { bytes, .. } => bytes.shrink_to_fit(),
            Data::Strings { ends, bytes } | Data::Bitmaps { ends, bytes } => {
                ends.shrink_to_fit();
                bytes.shrink_to_fit();
            }
            Data::Nullable { nulls, inner } => {
                nulls.shrink_to_fit();
                inner.shrink_to_fit();
            }
            Data::Dictionary {
                keys, codes, index, ..
            } => {
                index.slots.shrink_to_fit();
                keys.shrink_to_fit();
                codes.shrink_to_fit();
            }
            Data::Values(values) => values.shrink_to_fit(),
            Data::UInt8(_)
            | Data::UInt16(_)
            | Data::UInt32(_)
            | Data::UInt64(_)
            | Data::Int8(_)
            | Data::Int16(_)
            | Data::Int32(_)
            | Data::Int64(_)
            | Data::UInt128(_)
            | Data::Int128(_)
            | Data::Float32(_)
            | Data::Float64(_) => {
                with_numeric!(self, values, values.shrink_to_fit(), unreachable!())
            }
        }
    }

    /** Reserve storage for at least `additional` more rows. */
    fn reserve(&mut self, additional: usize) {
        match self {
            Data::Fixed { width, bytes, .. } => bytes.reserve(additional.saturating_mul(*width)),
            Data::Strings { ends, .. } | Data::Bitmaps { ends, .. } => ends.reserve(additional),
            Data::Nullable { nulls, inner } => {
                nulls.reserve(additional);
                inner.reserve(additional);
            }
            Data::Dictionary { codes, .. } => codes.reserve(additional),
            Data::Values(values) => values.reserve(additional),
            Data::UInt8(_)
            | Data::UInt16(_)
            | Data::UInt32(_)
            | Data::UInt64(_)
            | Data::Int8(_)
            | Data::Int16(_)
            | Data::Int32(_)
            | Data::Int64(_)
            | Data::UInt128(_)
            | Data::Int128(_)
            | Data::Float32(_)
            | Data::Float64(_) => {
                with_numeric!(self, values, values.reserve(additional), unreachable!())
            }
        }
    }

    /** Keep the first `rows` rows. */
    fn truncate(&mut self, rows: usize) {
        match self {
            Data::Fixed { width, bytes, .. } => bytes.truncate(rows * *width),
            Data::Strings { ends, bytes } | Data::Bitmaps { ends, bytes } => {
                ends.truncate(rows);
                bytes.truncate(ends.last().unwrap_or(0));
            }
            Data::Nullable { nulls, inner } => {
                nulls.truncate(rows);
                inner.truncate(rows);
            }
            Data::Dictionary {
                keys, codes, index, ..
            } => {
                codes.truncate(rows);
                if rows == 0 {
                    keys.truncate(0);
                    *index = DictionaryIndex::default();
                }
            }
            Data::Values(values) => values.truncate(rows),
            Data::UInt8(_)
            | Data::UInt16(_)
            | Data::UInt32(_)
            | Data::UInt64(_)
            | Data::Int8(_)
            | Data::Int16(_)
            | Data::Int32(_)
            | Data::Int64(_)
            | Data::UInt128(_)
            | Data::Int128(_)
            | Data::Float32(_)
            | Data::Float64(_) => {
                with_numeric!(self, values, values.truncate(rows), unreachable!())
            }
        }
    }

    fn width(&self) -> usize {
        with_numeric!(
            self,
            values,
            width_of(values),
            match self {
                Data::Fixed { width, .. } => *width,
                _ => 0,
            }
        )
    }

    /** The bytes of row `row` of a plain buffer: its `RowBinary` bytes, a string's without its length. */
    fn bytes_of(&self, row: usize) -> &[u8] {
        match self {
            Data::Fixed { width, bytes, .. } => &bytes[row * width..(row + 1) * width],
            Data::Strings { ends, bytes } | Data::Bitmaps { ends, bytes } => {
                &bytes[if row == 0 { 0 } else { ends.end(row - 1) }..ends.end(row)]
            }
            Data::Dictionary { keys, codes, .. } => keys.bytes_of(codes.get(row)),
            Data::Nullable { .. } | Data::Values(_) => &[],
            Data::UInt8(_)
            | Data::UInt16(_)
            | Data::UInt32(_)
            | Data::UInt64(_)
            | Data::Int8(_)
            | Data::Int16(_)
            | Data::Int32(_)
            | Data::Int64(_)
            | Data::UInt128(_)
            | Data::Int128(_)
            | Data::Float32(_)
            | Data::Float64(_) => {
                with_numeric!(self, values, bytes_of(values, row), unreachable!())
            }
        }
    }

    /** Append an unsigned integer to a fixed-width numeric buffer. */
    fn push_u64(&mut self, value: u64) -> Result<()> {
        match self {
            Data::UInt8(values) => {
                values.push(value as u8);
                Ok(())
            }
            Data::UInt16(values) => {
                values.push(value as u16);
                Ok(())
            }
            Data::UInt32(values) => {
                values.push(value as u32);
                Ok(())
            }
            Data::UInt64(values) => {
                values.push(value);
                Ok(())
            }
            Data::Int8(values) => {
                values.push(value as i8);
                Ok(())
            }
            Data::Int16(values) => {
                values.push(value as i16);
                Ok(())
            }
            Data::Int32(values) => {
                values.push(value as i32);
                Ok(())
            }
            Data::Int64(values) => {
                values.push(value as i64);
                Ok(())
            }
            Data::UInt128(values) => {
                values.push(value as u128);
                Ok(())
            }
            Data::Int128(values) => {
                values.push(value as i128);
                Ok(())
            }
            Data::Fixed { width, bytes, .. } if *width <= 8 => {
                bytes.extend_from_slice(&value.to_le_bytes()[..*width]);
                Ok(())
            }
            Data::Nullable { nulls, inner } => {
                inner.push_u64(value)?;
                nulls.push(0);
                Ok(())
            }
            _ => Err(Error::internal(
                "an unsigned integer appended to a non-integer buffer",
            )),
        }
    }

    /** Append a signed integer to a fixed-width numeric buffer. */
    fn push_i64(&mut self, value: i64) -> Result<()> {
        match self {
            Data::UInt8(values) => {
                values.push(value as u8);
                Ok(())
            }
            Data::UInt16(values) => {
                values.push(value as u16);
                Ok(())
            }
            Data::UInt32(values) => {
                values.push(value as u32);
                Ok(())
            }
            Data::UInt64(values) => {
                values.push(value as u64);
                Ok(())
            }
            Data::Int8(values) => {
                values.push(value as i8);
                Ok(())
            }
            Data::Int16(values) => {
                values.push(value as i16);
                Ok(())
            }
            Data::Int32(values) => {
                values.push(value as i32);
                Ok(())
            }
            Data::Int64(values) => {
                values.push(value);
                Ok(())
            }
            Data::UInt128(values) => {
                values.push(value as u128);
                Ok(())
            }
            Data::Int128(values) => {
                values.push(value as i128);
                Ok(())
            }
            Data::Fixed { width, bytes, .. } if *width <= 8 => {
                bytes.extend_from_slice(&value.to_le_bytes()[..*width]);
                Ok(())
            }
            Data::Nullable { nulls, inner } => {
                inner.push_i64(value)?;
                nulls.push(0);
                Ok(())
            }
            _ => Err(Error::internal(
                "a signed integer appended to a non-integer buffer",
            )),
        }
    }

    /** Append a floating-point number to a float buffer. */
    fn push_f64(&mut self, ty: &DataType, value: f64) -> Result<()> {
        match self {
            Data::Float32(values) => {
                values.push(value as f32);
                Ok(())
            }
            Data::Float64(values) => {
                values.push(value);
                Ok(())
            }
            Data::Fixed {
                ty: DataType::Float32,
                bytes,
                ..
            } => {
                bytes.extend_from_slice(&(value as f32).to_le_bytes());
                Ok(())
            }
            Data::Fixed {
                ty: DataType::Float64,
                bytes,
                ..
            } => {
                bytes.extend_from_slice(&value.to_le_bytes());
                Ok(())
            }
            Data::Nullable { nulls, inner } => {
                inner.push_f64(nullable_inner(ty), value)?;
                nulls.push(0);
                Ok(())
            }
            _ => Err(Error::internal("a float appended to a non-float buffer")),
        }
    }

    /** Append string bytes without constructing a `Value`. */
    fn push_parts<'s>(&mut self, parts: impl IntoIterator<Item = &'s [u8]>) -> Result<()> {
        match self {
            Data::Strings { ends, bytes } => {
                for part in parts {
                    bytes.extend_from_slice(part);
                }
                ends.push(bytes.len());
                Ok(())
            }
            Data::Nullable { nulls, inner } => {
                inner.push_parts(parts)?;
                nulls.push(0);
                Ok(())
            }
            _ => Err(Error::internal(
                "string bytes appended to a non-string buffer",
            )),
        }
    }

    /** Append a row of the type's default value: what a `Nullable` holds under a NULL. */
    fn push_default(&mut self, ty: &DataType) {
        match self {
            Data::Fixed { default, bytes, .. } => bytes.extend_from_slice(default),
            Data::Strings { ends, bytes } | Data::Bitmaps { ends, bytes } => ends.push(bytes.len()),
            Data::Nullable { nulls, inner } => {
                nulls.push(1);
                inner.push_default(nullable_inner(ty));
            }
            Data::Values(values) => values.push(ty.default_value()),
            _ => self
                .push(ty, ty.default_value())
                .expect("the type's default value always fits its buffer"),
        }
    }

    fn push_numeric(&mut self, ty: &DataType, value: &Value) -> Result<()> {
        let width = fixed_size(ty).unwrap_or(0);
        let mut bytes = Vec::with_capacity(width);
        let written = write_value(ty, value, &mut bytes);
        if written.is_err() || bytes.len() != width {
            return Err(mismatch(ty, value));
        }
        let bytes = &bytes[..];
        let err = || mismatch(ty, value);
        match self {
            Data::UInt8(values) => values.push(bytes[0]),
            Data::UInt16(values) => {
                values.push(u16::from_le_bytes(bytes.try_into().map_err(|_| err())?))
            }
            Data::UInt32(values) => {
                values.push(u32::from_le_bytes(bytes.try_into().map_err(|_| err())?))
            }
            Data::UInt64(values) => {
                values.push(u64::from_le_bytes(bytes.try_into().map_err(|_| err())?))
            }
            Data::Int8(values) => values.push(bytes[0] as i8),
            Data::Int16(values) => {
                values.push(i16::from_le_bytes(bytes.try_into().map_err(|_| err())?))
            }
            Data::Int32(values) => {
                values.push(i32::from_le_bytes(bytes.try_into().map_err(|_| err())?))
            }
            Data::Int64(values) => {
                values.push(i64::from_le_bytes(bytes.try_into().map_err(|_| err())?))
            }
            Data::UInt128(values) => {
                values.push(u128::from_le_bytes(bytes.try_into().map_err(|_| err())?))
            }
            Data::Int128(values) => {
                values.push(i128::from_le_bytes(bytes.try_into().map_err(|_| err())?))
            }
            Data::Float32(values) => {
                values.push(f32::from_le_bytes(bytes.try_into().map_err(|_| err())?))
            }
            Data::Float64(values) => {
                values.push(f64::from_le_bytes(bytes.try_into().map_err(|_| err())?))
            }
            _ => return Err(err()),
        }
        Ok(())
    }

    /**
     * Append `value`, a value of `ty` (the type this data holds).
     *
     * # Errors
     *
     * `INTERNAL_ERROR` when `value` is not one of `ty`; the data is then as it was.
     */
    fn push(&mut self, ty: &DataType, value: Value) -> Result<()> {
        if !matches!(
            self,
            Data::Fixed { .. }
                | Data::Strings { .. }
                | Data::Bitmaps { .. }
                | Data::Nullable { .. }
                | Data::Dictionary { .. }
                | Data::Values(_)
        ) {
            return self.push_numeric(ty, &value);
        }
        match self {
            Data::Fixed {
                ty, width, bytes, ..
            } => {
                let start = bytes.len();
                let written = write_value(ty, &value, bytes);
                if written.is_err() || bytes.len() != start + *width {
                    bytes.truncate(start);
                    return Err(mismatch(ty, &value));
                }
            }
            Data::Strings { ends, bytes } => {
                let Value::String(text) = value else {
                    return Err(mismatch(ty, &value));
                };
                bytes.extend_from_slice(&text);
                ends.push(bytes.len());
            }
            Data::Bitmaps { ends, bytes } => {
                let Value::Bitmap(bm) = value else {
                    return Err(mismatch(ty, &value));
                };
                bm.to_bytes(bytes);
                ends.push(bytes.len());
            }
            Data::Nullable { nulls, inner } => {
                if value.is_null() {
                    nulls.push(1);
                    inner.push_default(nullable_inner(ty));
                } else {
                    inner.push(nullable_inner(ty), value)?;
                    nulls.push(0);
                }
            }
            Data::Dictionary {
                keys,
                codes,
                nullable,
                index,
            } => {
                let key_type = nullable_inner(ty);
                if keys.len() == 0 {
                    if *nullable {
                        keys.push(key_type, key_type.default_value())?;
                    }
                    keys.push(key_type, key_type.default_value())?;
                }
                if value.is_null() {
                    if !*nullable {
                        return Err(mismatch(ty, &value));
                    }
                    codes.push(0);
                    return Ok(());
                }
                let encoded;
                let bytes = match &value {
                    Value::String(bytes) => &bytes[..],
                    _ => {
                        encoded = {
                            let mut bytes = Vec::new();
                            write_value(key_type, &value, &mut bytes)?;
                            bytes
                        };
                        &encoded[..]
                    }
                };
                let code = index.find(keys, *nullable, bytes).unwrap_or(keys.len());
                if code == keys.len() {
                    keys.push(key_type, value)?;
                    index.insert(keys.bytes_of(code), code);
                }
                codes.push(code);
            }
            Data::Values(values) => values.push(value),
            _ => unreachable!(),
        }
        Ok(())
    }

    /** Remap each used source code once, preserving first-occurrence dictionary order. */
    fn append_codes(&mut self, other: &Data, rows: impl Iterator<Item = usize>) -> Result<()> {
        let (
            Self::Dictionary {
                keys,
                codes,
                index,
                nullable,
            },
            Self::Dictionary {
                keys: source,
                codes: input,
                nullable: source_nullable,
                ..
            },
        ) = (self, other)
        else {
            return Err(Error::internal("dictionary codes require two dictionaries"));
        };
        let mut mapping = vec![usize::MAX; source.len()];
        for row in rows {
            let source_code = input.get(row);
            let code = &mut mapping[source_code];
            if *code == usize::MAX {
                let bytes = source.bytes_of(source_code);
                *code = if *source_nullable && source_code == 0 {
                    0
                } else if let Some(slot) = index.find(keys, *nullable, bytes) {
                    slot
                } else {
                    let slot = keys.len();
                    keys.push_from(source, source_code)?;
                    index.insert(bytes, slot);
                    slot
                };
            }
            codes.push(*code);
        }
        Ok(())
    }

    /**
     * Append row `row` of `other`, data of the same type.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` when `other` holds its rows otherwise: a buffer of another type.
     */
    fn push_from(&mut self, other: &Data, row: usize) -> Result<()> {
        match (self, other) {
            (Data::UInt8(values), Data::UInt8(other)) => {
                values.push(other[row]);
            }
            (Data::UInt16(values), Data::UInt16(other)) => {
                values.push(other[row]);
            }
            (Data::UInt32(values), Data::UInt32(other)) => {
                values.push(other[row]);
            }
            (Data::UInt64(values), Data::UInt64(other)) => {
                values.push(other[row]);
            }
            (Data::Int8(values), Data::Int8(other)) => {
                values.push(other[row]);
            }
            (Data::Int16(values), Data::Int16(other)) => {
                values.push(other[row]);
            }
            (Data::Int32(values), Data::Int32(other)) => {
                values.push(other[row]);
            }
            (Data::Int64(values), Data::Int64(other)) => {
                values.push(other[row]);
            }
            (Data::UInt128(values), Data::UInt128(other)) => {
                values.push(other[row]);
            }
            (Data::Int128(values), Data::Int128(other)) => {
                values.push(other[row]);
            }
            (Data::Float32(values), Data::Float32(other)) => {
                values.push(other[row]);
            }
            (Data::Float64(values), Data::Float64(other)) => {
                values.push(other[row]);
            }
            (
                Data::Fixed { width, bytes, .. },
                Data::Fixed {
                    width: other_width, ..
                },
            ) if width == other_width => {
                bytes.extend_from_slice(other.bytes_of(row));
            }
            (Data::Strings { ends, bytes }, Data::Strings { .. })
            | (Data::Bitmaps { ends, bytes }, Data::Bitmaps { .. }) => {
                bytes.extend_from_slice(other.bytes_of(row));
                ends.push(bytes.len());
            }
            (
                Data::Strings { ends, bytes },
                Data::Dictionary {
                    nullable: false, ..
                },
            ) => {
                bytes.extend_from_slice(other.bytes_of(row));
                ends.push(bytes.len());
            }
            (
                Data::Nullable { nulls, inner },
                Data::Nullable {
                    nulls: other_nulls,
                    inner: other_inner,
                },
            ) => {
                inner.push_from(other_inner, row)?;
                nulls.push(other_nulls[row]);
            }
            (Data::Nullable { nulls, inner }, other) => {
                inner.push_from(other, row)?;
                nulls.push(0);
            }
            (Data::Values(values), Data::Values(other_values)) => {
                values.push(other_values[row].clone())
            }
            (
                Data::Dictionary {
                    keys,
                    codes,
                    nullable,
                    index,
                },
                Data::Dictionary {
                    keys: other_keys,
                    codes: other_codes,
                    nullable: other_nullable,
                    ..
                },
            ) if *nullable == *other_nullable || (*nullable && !*other_nullable) => {
                if keys.len() == 0 {
                    if *nullable && !*other_nullable {
                        // Widening LowCardinality(T) into LowCardinality(Nullable(T)) reserves
                        // slot 0 for NULL and slot 1 for the non-null default value.
                        keys.push_from(other_keys, 0)?;
                        keys.push_from(other_keys, 0)?;
                    } else {
                        for reserved in 0..=usize::from(*nullable) {
                            keys.push_from(other_keys, reserved)?;
                        }
                    }
                }
                let other = other_codes.get(row);
                if *other_nullable && other == 0 {
                    codes.push(0);
                    return Ok(());
                }
                let bytes = other_keys.bytes_of(other);
                let code = index.find(keys, *nullable, bytes).unwrap_or(keys.len());
                if code == keys.len() {
                    keys.push_from(other_keys, other)?;
                    index.insert(bytes, code);
                }
                codes.push(code);
            }
            _ => {
                return Err(Error::internal(
                    "a row copied between column buffers of two types",
                ));
            }
        }
        Ok(())
    }

    /** Row `row` as a value of `ty`. */
    fn value(&self, ty: &DataType, row: usize) -> Result<Value> {
        if !matches!(
            self,
            Data::Fixed { .. }
                | Data::Strings { .. }
                | Data::Bitmaps { .. }
                | Data::Nullable { .. }
                | Data::Dictionary { .. }
                | Data::Values(_)
        ) {
            return read_value(ty, &mut self.bytes_of(row));
        }
        Ok(match self {
            Data::Fixed { ty, .. } => read_value(ty, &mut self.bytes_of(row))?,
            Data::Strings { .. } => Value::String(self.bytes_of(row).into()),
            Data::Bitmaps { .. } => Value::Bitmap(BitmapValue::from_bytes(self.bytes_of(row))?),
            Data::Nullable { nulls, inner } => match nulls[row] {
                0 => inner.value(nullable_inner(ty), row)?,
                _ => Value::Null,
            },
            Data::Dictionary {
                keys,
                codes,
                nullable,
                ..
            } => {
                let code = codes.get(row);
                if *nullable && code == 0 {
                    Value::Null
                } else {
                    keys.value(nullable_inner(ty), code)?
                }
            }
            Data::Values(values) => values[row].clone(),
            _ => unreachable!(),
        })
    }

    /** Compare row `row` with row `other_row` of `other`, data of the same type `ty`. */
    fn compare_at(
        &self,
        ty: &DataType,
        row: usize,
        other: &Data,
        other_row: usize,
        nulls: NullOrder,
    ) -> Ordering {
        match (self, other) {
            (Data::Fixed { ty, .. }, Data::Fixed { .. }) => {
                compare_fixed(ty, self.bytes_of(row), other.bytes_of(other_row), nulls)
            }
            (Data::Strings { .. }, Data::Strings { .. }) => compare_bytes(
                self.bytes_of(row),
                other.bytes_of(other_row),
                Collation::Binary,
            ),
            (
                Data::Nullable { nulls: x, inner },
                Data::Nullable {
                    nulls: y,
                    inner: other_inner,
                },
            ) => {
                let greatest = nulls == NullOrder::Greatest;
                match (x[row] != 0, y[other_row] != 0) {
                    (true, true) => Ordering::Equal,
                    (true, false) => {
                        if greatest {
                            Ordering::Greater
                        } else {
                            Ordering::Less
                        }
                    }
                    (false, true) => {
                        if greatest {
                            Ordering::Less
                        } else {
                            Ordering::Greater
                        }
                    }
                    (false, false) => {
                        inner.compare_at(nullable_inner(ty), row, other_inner, other_row, nulls)
                    }
                }
            }
            (Data::Values(x), Data::Values(y)) => {
                compare_values(ty, &x[row], &y[other_row], nulls, Collation::Binary)
            }
            // Buffers of two types: their values, as `compare_values` orders them.
            (x, y) => match (x.value(ty, row), y.value(ty, other_row)) {
                (Ok(a), Ok(b)) => compare_values(ty, &a, &b, nulls, Collation::Binary),
                _ => Ordering::Equal,
            },
        }
    }

    /**
     * Append rows `rows` of a plain buffer, in that order, to `out` as `RowBinary`: a
     * scalar's bytes, a string's length and bytes.
     */
    fn write_plain(&self, rows: &[u32], out: &mut Vec<u8>) {
        if !matches!(
            self,
            Data::Fixed { .. }
                | Data::Strings { .. }
                | Data::Bitmaps { .. }
                | Data::Nullable { .. }
                | Data::Dictionary { .. }
                | Data::Values(_)
        ) {
            for &row in rows {
                out.extend_from_slice(self.bytes_of(row as usize));
            }
            return;
        }
        match self {
            Data::Fixed { width, .. } => {
                out.reserve(rows.len() * width);
                for &row in rows {
                    out.extend_from_slice(self.bytes_of(row as usize));
                }
            }
            Data::Strings { .. } | Data::Bitmaps { .. } => {
                for &row in rows {
                    let bytes = self.bytes_of(row as usize);
                    write_var_uint(bytes.len() as u64, out);
                    out.extend_from_slice(bytes);
                }
            }
            Data::Dictionary {
                keys,
                nullable: false,
                ..
            } if matches!(keys.as_ref(), Data::Strings { .. }) => {
                for &row in rows {
                    let bytes = self.bytes_of(row as usize);
                    write_var_uint(bytes.len() as u64, out);
                    out.extend_from_slice(bytes);
                }
            }
            Data::Nullable { .. } | Data::Dictionary { .. } | Data::Values(_) => {}
            _ => unreachable!(),
        }
    }

    /**
     * Read `rows` `RowBinary` values into a plain buffer from the front of `input`,
     * advancing it past them.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when the bytes end first or hold what no value of the type is (a
     * `Bool` of 2, a number that is no element of an `Enum`). The buffer may then hold
     * some of the rows.
     */
    fn read_plain(&mut self, ty: &DataType, rows: usize, input: &mut &[u8]) -> Result<()> {
        if !matches!(
            self,
            Data::Fixed { .. }
                | Data::Strings { .. }
                | Data::Bitmaps { .. }
                | Data::Nullable { .. }
                | Data::Dictionary { .. }
                | Data::Values(_)
        ) {
            let run = take(
                input,
                rows.checked_mul(self.width())
                    .ok_or_else(|| corrupt("too many rows"))?,
            )?;
            if matches!(
                ty,
                DataType::Bool | DataType::Enum8(_) | DataType::Enum16(_)
            ) {
                for mut value in run.chunks_exact(self.width()) {
                    read_value(ty, &mut value)?;
                }
            }
            with_numeric!(self, values, append_native(values, run), unreachable!());
            return Ok(());
        }
        match self {
            Data::Fixed {
                ty, width, bytes, ..
            } => {
                let run = take(
                    input,
                    rows.checked_mul(*width)
                        .ok_or_else(|| corrupt("too many rows"))?,
                )?;
                // The values of these types are checked as `RowBinary` reads them; every
                // other fixed-width value is any bytes of its width.
                if matches!(
                    ty,
                    DataType::Bool | DataType::Enum8(_) | DataType::Enum16(_)
                ) {
                    for mut value in run.chunks_exact(*width) {
                        read_value(ty, &mut value)?;
                    }
                }
                bytes.extend_from_slice(run);
            }
            Data::Strings { ends, bytes } => {
                // Every row takes at least its length's byte: no more rows than bytes.
                if rows > input.len() {
                    return Err(corrupt(format!("{rows} strings in {} bytes", input.len())));
                }
                ends.reserve(rows);
                bytes.reserve(
                    input
                        .len()
                        .saturating_sub(rows)
                        .min(rows.saturating_mul(16)),
                );
                for _ in 0..rows {
                    let text = match input.split_first() {
                        Some((&len, rest)) if len < 128 => {
                            *input = rest;
                            take(input, usize::from(len))?
                        }
                        _ => {
                            let len = read_var_uint(input)?;
                            take(
                                input,
                                usize::try_from(len)
                                    .map_err(|_| corrupt(format!("a string of {len} bytes")))?,
                            )?
                        }
                    };
                    bytes.extend_from_slice(text);
                    ends.push(bytes.len());
                }
            }
            Data::Bitmaps { ends, bytes } => {
                if rows > input.len() {
                    return Err(corrupt(format!("{rows} bitmaps in {} bytes", input.len())));
                }
                ends.reserve(rows);
                for _ in 0..rows {
                    let len = read_var_uint(input)?;
                    let payload = take(
                        input,
                        usize::try_from(len)
                            .map_err(|_| corrupt(format!("a bitmap of {len} bytes")))?,
                    )?;
                    if !payload.is_empty() {
                        BitmapValue::from_bytes(payload)?;
                    }
                    bytes.extend_from_slice(payload);
                    ends.push(bytes.len());
                }
            }
            Data::Nullable { .. } | Data::Dictionary { .. } | Data::Values(_) => {
                return Err(Error::internal("a composite column buffer read as plain"));
            }
            _ => unreachable!(),
        }
        Ok(())
    }
}

/**
 * Compare two values of the fixed-width scalar type `ty`, given as their `RowBinary`
 * bytes, in the order `compare_values` gives the values: integers (and the types held
 * as integers) by their number without decoding them, the other types by their values.
 */
fn compare_fixed(ty: &DataType, a: &[u8], b: &[u8], nulls: NullOrder) -> Ordering {
    let le = |bytes: &[u8]| {
        let mut wide = [0u8; 8];
        wide[..bytes.len()].copy_from_slice(bytes);
        u64::from_le_bytes(wide)
    };
    // Sign-extend a little-endian integer of `bytes.len()` bytes.
    let signed = |bytes: &[u8]| {
        let shift = 64 - 8 * bytes.len() as u32;
        ((le(bytes) << shift) as i64) >> shift
    };
    match ty {
        DataType::Bool
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Date
        | DataType::DateTime(_)
        | DataType::IPv4 => le(a).cmp(&le(b)),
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
        | DataType::Enum16(_) => signed(a).cmp(&signed(b)),
        DataType::Decimal { .. } if a.len() <= 8 => signed(a).cmp(&signed(b)),
        // A `FixedString` orders by its bytes; an `IPv6`'s bytes are its number, big-endian.
        DataType::FixedString(_) | DataType::IPv6 => a.cmp(b),
        _ => match (read_value(ty, &mut &a[..]), read_value(ty, &mut &b[..])) {
            (Ok(x), Ok(y)) => compare_values(ty, &x, &y, nulls, Collation::Binary),
            // Bytes the buffer took are bytes of a value: no other case.
            _ => a.cmp(b),
        },
    }
}

/** The inner type of a `Nullable`, or the type itself. */
fn nullable_inner(ty: &DataType) -> &DataType {
    match ty {
        DataType::Nullable(inner) => inner,
        ty => ty,
    }
}

/**
 * The type the rows of a column of `ty` are held as: the argument of a
 * `SimpleAggregateFunction`, and the inner type of a `LowCardinality` held by its keys.
 */
fn held_type(ty: &DataType, low_cardinality: bool) -> &DataType {
    let storage = match ty {
        DataType::SimpleAggregateFunction(sig) => &sig.args[0],
        ty => ty,
    };
    match storage {
        DataType::LowCardinality(inner) if low_cardinality => inner,
        storage => storage,
    }
}

/** Return a candidate period. The caller must verify its row boundary using the string decoder. */
fn string_period(encoded: &[u8], rows: usize) -> (usize, usize) {
    let mut bytes = encoded.len();
    let mut period = rows;
    while period.is_multiple_of(2) && bytes.is_multiple_of(2) && bytes != 0 {
        let half = bytes / 2;
        if encoded[..half] != encoded[half..bytes] {
            break;
        }
        period /= 2;
        bytes = half;
    }
    // A final granule can hold an odd number of copies of the same short period.
    // Test row counts that divide the remaining input; decoding verifies the boundary.
    if period >= 32 {
        for prefix in 1..=64.min(period / 2) {
            if !period.is_multiple_of(prefix) {
                continue;
            }
            let copies = period / prefix;
            if !bytes.is_multiple_of(copies) {
                continue;
            }
            let span = bytes / copies;
            if span != 0 && encoded[span..bytes] == encoded[..bytes - span] {
                return (prefix, span);
            }
        }
    }
    (period, bytes)
}

impl ColumnBuffer {
    /**
     * An empty buffer for the rows of a column of `ty`.
     *
     * # Examples
     *
     * ```
     * use coordinator_columns::ColumnBuffer;
     * use coordinator_types::DataType;
     *
     * let column = ColumnBuffer::new(&DataType::Int64);
     * assert!(column.is_empty());
     * ```
     */
    pub fn new(ty: &DataType) -> ColumnBuffer {
        let storage = match ty {
            DataType::SimpleAggregateFunction(sig) => &sig.args[0],
            ty => ty,
        };
        let (data, low_cardinality) = match storage {
            DataType::LowCardinality(inner) => {
                let (key_type, nullable) = low_cardinality::keys_of(inner);
                match Data::plain(key_type) {
                    Some(mut keys) => {
                        if nullable {
                            keys.push(key_type, key_type.default_value())
                                .expect("a dictionary default fits its keys");
                        }
                        keys.push(key_type, key_type.default_value())
                            .expect("a dictionary default fits its keys");
                        (
                            Data::Dictionary {
                                keys: Box::new(keys),
                                index: DictionaryIndex::default(),
                                codes: Codes::new(),
                                nullable,
                            },
                            true,
                        )
                    }
                    None => (Data::Values(Vec::new()), false),
                }
            }
            storage => (
                Data::typed(storage).unwrap_or(Data::Values(Vec::new())),
                false,
            ),
        };
        ColumnBuffer {
            ty: ty.clone(),
            data,
            low_cardinality,
            cycles: Vec::new(),
        }
    }

    /** Build a non-nullable `Float64` column directly from its dense values. */
    pub fn from_f64(values: Vec<f64>) -> Self {
        Self {
            ty: DataType::Float64,
            data: Data::Float64(values),
            cycles: Vec::new(),
            low_cardinality: false,
        }
    }

    /** Whether this buffer holds a plain non-nullable, non-dictionary `Float64` vector. */
    pub fn is_plain_f64(&self) -> bool {
        self.ty == DataType::Float64
            && !self.low_cardinality
            && matches!(self.data, Data::Float64(_))
    }

    /** Unwrap the backing `Vec<f64>` of a plain non-nullable `Float64` buffer for in-place reuse. */
    pub fn into_f64_vec(self) -> Option<Vec<f64>> {
        if self.ty == DataType::Float64
            && !self.low_cardinality
            && let Data::Float64(values) = self.data
        {
            Some(values)
        } else {
            None
        }
    }

    /** Build a Float32 column from values already rounded to single precision. */
    pub fn from_f32(values: Vec<f32>) -> Self {
        Self {
            ty: DataType::Float32,
            data: Data::Float32(values),
            cycles: Vec::new(),
            low_cardinality: false,
        }
    }

    /** Encode UUIDs directly into the fixed-width column, with the high limb first. */
    pub fn from_uuids(values: impl ExactSizeIterator<Item = Result<u128>>) -> Result<Self> {
        let mut output = Self::new(&DataType::Uuid);
        let Data::Fixed { bytes, .. } = &mut output.data else {
            unreachable!()
        };
        bytes.reserve(values.len() * 16);
        for value in values {
            let value = value?;
            bytes.extend_from_slice(&((value >> 64) as u64).to_le_bytes());
            bytes.extend_from_slice(&(value as u64).to_le_bytes());
        }
        Ok(output)
    }

    /** Collect equal-width byte strings directly into the column's contiguous storage. */
    pub fn from_fixed_strings<const N: usize>(
        rows: impl ExactSizeIterator<Item = [u8; N]>,
    ) -> Self {
        const { assert!(N > 0 && N <= coordinator_types::MAX_FIXED_STRING_SIZE as usize) };
        let mut output = Self::new(&DataType::FixedString(N as u32));
        let Data::Fixed { bytes, .. } = &mut output.data else {
            unreachable!()
        };
        *bytes = rows.collect::<Vec<_>>().into_flattened();
        output
    }

    /** Build a dense String column. For each row, append its bytes to the shared
     * buffer; offsets record the end of each string, including empty strings. */
    pub fn from_string_rows(rows: usize, mut append: impl FnMut(usize, &mut Vec<u8>)) -> Self {
        let mut ends = Offsets::U32(Vec::with_capacity(rows));
        let mut bytes = Vec::with_capacity(rows.saturating_mul(16));
        for row in 0..rows {
            append(row, &mut bytes);
            ends.push(bytes.len());
        }
        Self {
            ty: DataType::String,
            data: Data::Strings { ends, bytes },
            cycles: Vec::new(),
            low_cardinality: false,
        }
    }

    /** Build a Date column from exact UTC or local calendar day numbers. */
    pub fn from_dates(values: Vec<u16>) -> Self {
        Self {
            ty: DataType::Date,
            data: Data::UInt16(values),
            cycles: Vec::new(),
            low_cardinality: false,
        }
    }

    /** Build a Date32 column from signed calendar day numbers. */
    pub fn from_date32(values: Vec<i32>) -> Self {
        Self {
            ty: DataType::Date32,
            data: Data::Int32(values),
            cycles: Vec::new(),
            low_cardinality: false,
        }
    }

    /** Build a DateTime column from UTC epoch seconds, retaining its declared time zone. */
    pub fn from_datetime(
        values: Vec<u32>,
        zone: Option<coordinator_types::time::TimeZone>,
    ) -> Self {
        Self {
            ty: DataType::DateTime(zone),
            data: Data::UInt32(values),
            cycles: Vec::new(),
            low_cardinality: false,
        }
    }

    /** Build a non-nullable UInt64 column directly from its dense values. */
    pub fn from_u64(values: Vec<u64>) -> Self {
        Self {
            ty: DataType::UInt64,
            data: Data::UInt64(values),
            cycles: Vec::new(),
            low_cardinality: false,
        }
    }

    /** Build an Int32 column from signed day differences or other native values. */
    pub fn from_i32(values: Vec<i32>) -> Self {
        Self {
            ty: DataType::Int32,
            data: Data::Int32(values),
            cycles: Vec::new(),
            low_cardinality: false,
        }
    }

    /** Build an Int8 column from its native values. */
    pub fn from_i8(values: Vec<i8>) -> Self {
        Self {
            ty: DataType::Int8,
            data: Data::Int8(values),
            cycles: Vec::new(),
            low_cardinality: false,
        }
    }

    /** Build an Int16 column from its native values. */
    pub fn from_i16(values: Vec<i16>) -> Self {
        Self {
            ty: DataType::Int16,
            data: Data::Int16(values),
            cycles: Vec::new(),
            low_cardinality: false,
        }
    }

    /** Build an Int64 column directly from its dense values. */
    pub fn from_i64(values: Vec<i64>) -> Self {
        Self {
            ty: DataType::Int64,
            data: Data::Int64(values),
            cycles: Vec::new(),
            low_cardinality: false,
        }
    }

    /** Build a Decimal64 column from unscaled signed mantissas at its bound scale. */
    pub fn from_decimal64(ty: &DataType, values: Vec<i64>) -> Result<Self> {
        if !matches!(
            ty,
            DataType::Decimal {
                precision: 10..=18,
                ..
            }
        ) {
            return Err(Error::internal(format!(
                "invalid Decimal64 result type {ty}"
            )));
        }
        Ok(Self {
            ty: ty.clone(),
            data: Data::Int64(values),
            cycles: Vec::new(),
            low_cardinality: false,
        })
    }

    /** Attach the selected rows' null map to a dense numeric result. */
    pub fn with_numeric_nulls(mut self, nulls: Vec<u8>) -> Result<Self> {
        if nulls.len() != self.len()
            || !matches!(
                self.ty,
                DataType::Bool
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::Int64
                    | DataType::UInt64
                    | DataType::Float64
            )
        {
            return Err(Error::internal("invalid null map for a numeric column"));
        }
        self.ty = self.ty.make_nullable();
        self.data = Data::Nullable {
            inner: Box::new(self.data),
            nulls,
        };
        Ok(self)
    }

    /** Build a byte predicate from known non-NULL values, preserving its declared type. */
    pub fn from_u8(ty: &DataType, values: Vec<u8>) -> Result<Self> {
        if !matches!(ty.remove_nullable(), DataType::Bool | DataType::UInt8) {
            return Err(Error::internal(format!(
                "cannot build a byte mask of type {ty}"
            )));
        }
        let data = if matches!(ty, DataType::Nullable(_)) {
            Data::Nullable {
                nulls: vec![0; values.len()],
                inner: Box::new(Data::UInt8(values)),
            }
        } else {
            Data::UInt8(values)
        };
        Ok(Self {
            ty: ty.clone(),
            data,
            cycles: Vec::new(),
            low_cardinality: false,
        })
    }

    /**
     * Build a plain `DataType::String` column directly from cumulative ending byte offsets
     * (`ends.len() == row_count`, monotonically non-decreasing, last <= `bytes.len()`) and
     * contiguous UTF-8/binary `bytes`.
     *
     * # Errors
     *
     * `FORMAT_ERROR` if `ends` is not monotonic or references past `bytes.len()`.
     */
    pub fn from_string_ends(ends: Vec<u32>, bytes: Vec<u8>) -> Result<Self> {
        let mut prev = 0u32;
        for &end in &ends {
            if end < prev || end as usize > bytes.len() {
                return Err(corrupt("string ends are out of order or out of bounds"));
            }
            prev = end;
        }
        Ok(Self {
            ty: DataType::String,
            data: Data::Strings {
                ends: Offsets::U32(ends),
                bytes,
            },
            cycles: Vec::new(),
            low_cardinality: false,
        })
    }

    /**
     * Build a plain `DataType::String` column backed by a compact `u8`-indexed dictionary.
     *
     * Keeps the declared `DataType::String` schema intact while avoiding per-row string byte
     * storage when accumulating low-cardinality string inputs.
     *
     * # Panics
     *
     * Panics in debug builds if `keys` is not a plain `DataType::String` buffer.
     */
    pub fn from_string_dict_u8(keys: ColumnBuffer, codes: Vec<u8>) -> Self {
        debug_assert!(matches!(keys.data, Data::Strings { .. }));
        Self {
            ty: DataType::String,
            data: Data::Dictionary {
                keys: Box::new(keys.data),
                codes: Codes::U8(codes),
                nullable: false,
                index: DictionaryIndex::default(),
            },
            cycles: Vec::new(),
            low_cardinality: false,
        }
    }

    /**
     * Build a plain `DataType::String` column backed by a compact `u16`-indexed dictionary.
     *
     * # Panics
     *
     * Panics in debug builds if `keys` is not a plain `DataType::String` buffer.
     */
    pub fn from_string_dict_u16(keys: ColumnBuffer, codes: Vec<u16>) -> Self {
        debug_assert!(matches!(keys.data, Data::Strings { .. }));
        Self {
            ty: DataType::String,
            data: Data::Dictionary {
                keys: Box::new(keys.data),
                codes: Codes::U16(codes),
                nullable: false,
                index: DictionaryIndex::default(),
            },
            cycles: Vec::new(),
            low_cardinality: false,
        }
    }

    /** Build a 16-bit unsigned column (`UInt16` or `Date`) from known non-NULL values. */
    pub fn from_u16(ty: &DataType, values: Vec<u16>) -> Result<Self> {
        if !matches!(ty.remove_nullable(), DataType::UInt16 | DataType::Date) {
            return Err(Error::internal(format!(
                "cannot build a 16-bit unsigned column of type {ty}"
            )));
        }
        let data = if matches!(ty, DataType::Nullable(_)) {
            Data::Nullable {
                nulls: vec![0; values.len()],
                inner: Box::new(Data::UInt16(values)),
            }
        } else {
            Data::UInt16(values)
        };
        Ok(Self {
            ty: ty.clone(),
            data,
            cycles: Vec::new(),
            low_cardinality: false,
        })
    }

    /** Build a UInt32 or IPv4 column without widening its native values. */
    pub fn from_u32(ty: &DataType, values: Vec<u32>) -> Result<Self> {
        if !matches!(ty, DataType::UInt32 | DataType::IPv4) {
            return Err(Error::internal(format!(
                "cannot build a 32-bit unsigned column of type {ty}"
            )));
        }
        Ok(Self {
            ty: ty.clone(),
            data: Data::UInt32(values),
            cycles: Vec::new(),
            low_cardinality: false,
        })
    }

    /** Build a non-nullable unsigned integer column in its physical width. */
    pub fn from_unsigned(ty: &DataType, values: Vec<u64>) -> Result<Self> {
        let data = match ty {
            DataType::Bool | DataType::UInt8 => {
                Data::UInt8(values.into_iter().map(|value| value as u8).collect())
            }
            DataType::UInt16 => {
                Data::UInt16(values.into_iter().map(|value| value as u16).collect())
            }
            DataType::UInt32 | DataType::IPv4 => {
                Data::UInt32(values.into_iter().map(|value| value as u32).collect())
            }
            DataType::UInt64 => Data::UInt64(values),
            _ => {
                return Err(Error::internal(format!(
                    "cannot build an unsigned integer column of type {ty}"
                )));
            }
        };
        Ok(Self {
            ty: ty.clone(),
            data,
            cycles: Vec::new(),
            low_cardinality: false,
        })
    }

    /** The column's type. */
    pub fn data_type(&self) -> &DataType {
        &self.ty
    }

    /** Read a primitive cell without constructing a borrowed descriptor for the entire column. */
    #[inline]
    pub(crate) fn unsigned_at(&self, row: usize) -> Option<u64> {
        match &self.data {
            Data::UInt64(v) => Some(v[row]),
            Data::UInt32(v) => Some(v[row] as u64),
            Data::UInt16(v) => Some(v[row] as u64),
            Data::UInt8(v) => Some(v[row] as u64),
            _ if self.null_at(row) => None,
            _ => self.view().as_u64(row),
        }
    }
    #[inline]
    pub(crate) fn signed_at(&self, row: usize) -> Option<i64> {
        match &self.data {
            Data::Int64(v) => Some(v[row]),
            Data::Int32(v) => Some(v[row] as i64),
            Data::UInt64(v) => Some(v[row] as i64),
            _ if self.null_at(row) => None,
            _ => self.view().as_i64(row),
        }
    }
    #[inline]
    pub(crate) fn float_at(&self, row: usize) -> Option<f64> {
        match &self.data {
            Data::Float64(v) => Some(v[row]),
            Data::Float32(v) => Some(v[row] as f64),
            _ if self.null_at(row) => None,
            _ => self.view().as_f64(row),
        }
    }
    #[inline]
    pub(crate) fn bytes_at(&self, row: usize) -> Option<&[u8]> {
        match &self.data {
            Data::Nullable { .. } | Data::Dictionary { .. } => {
                if self.null_at(row) {
                    None
                } else {
                    self.view().as_bytes(row)
                }
            }
            Data::Values(values) => values[row].as_bytes(),
            plain => Some(plain.bytes_of(row)),
        }
    }
    #[inline]
    pub(crate) fn null_at(&self, row: usize) -> bool {
        let data = match &self.data {
            Data::Nullable { inner, nulls } => {
                if nulls[row] != 0 {
                    return true;
                }
                inner.as_ref()
            }
            data => data,
        };
        match data {
            Data::Nullable { .. } => self.view().is_null(row),
            Data::Values(v) => v[row].is_null(),
            Data::Dictionary {
                codes, nullable, ..
            } => *nullable && codes.get(row) == 0,
            _ => false,
        }
    }

    /** Append the selected rows, copying contiguous primitive columns a slice at a time. */
    pub fn extend_column(&mut self, column: &crate::Column) -> Result<()> {
        if let Some((source, selection)) = column.buffer()
            && source.ty == self.ty
            && !source.low_cardinality
            && let Some(range) = match selection {
                crate::RowSelection::All => Some(0..source.len()),
                crate::RowSelection::Range { start, end } => Some(*start as usize..*end as usize),
                _ => None,
            }
        {
            match (&mut self.data, &source.data) {
                (Data::UInt8(out), Data::UInt8(src)) => {
                    out.extend_from_slice(&src[range]);
                    return Ok(());
                }
                (Data::UInt16(out), Data::UInt16(src)) => {
                    out.extend_from_slice(&src[range]);
                    return Ok(());
                }
                (Data::UInt32(out), Data::UInt32(src)) => {
                    out.extend_from_slice(&src[range]);
                    return Ok(());
                }
                (Data::UInt64(out), Data::UInt64(src)) => {
                    out.extend_from_slice(&src[range]);
                    return Ok(());
                }
                (Data::Int8(out), Data::Int8(src)) => {
                    out.extend_from_slice(&src[range]);
                    return Ok(());
                }
                (Data::Int16(out), Data::Int16(src)) => {
                    out.extend_from_slice(&src[range]);
                    return Ok(());
                }
                (Data::Int32(out), Data::Int32(src)) => {
                    out.extend_from_slice(&src[range]);
                    return Ok(());
                }
                (Data::Int64(out), Data::Int64(src)) => {
                    out.extend_from_slice(&src[range]);
                    return Ok(());
                }
                (Data::Float32(out), Data::Float32(src)) => {
                    out.extend_from_slice(&src[range]);
                    return Ok(());
                }
                (Data::Float64(out), Data::Float64(src)) => {
                    out.extend_from_slice(&src[range]);
                    return Ok(());
                }
                (
                    Data::Strings { ends, bytes },
                    Data::Strings {
                        ends: src_ends,
                        bytes: src,
                    },
                ) if !range.is_empty() => {
                    let rows_before = ends.len();
                    if range.start == 0
                        && range.end == source.len()
                        && self.cycles.last().map_or(0, |cycle| cycle.end) == rows_before
                        && let Some(cycles) = source.string_cycles()
                    {
                        self.cycles.extend(cycles.iter().map(|cycle| StringCycle {
                            start: rows_before + cycle.start,
                            end: rows_before + cycle.end,
                            period: cycle.period,
                        }));
                    }
                    let start = range.start.checked_sub(1).map_or(0, |r| src_ends.end(r));
                    let base = bytes.len();
                    bytes.extend_from_slice(&src[start..src_ends.end(range.end - 1)]);
                    for r in range {
                        ends.push(base + (src_ends.end(r) - start));
                    }
                    return Ok(());
                }
                (
                    Data::Bitmaps { ends, bytes },
                    Data::Bitmaps {
                        ends: src_ends,
                        bytes: src,
                    },
                ) if !range.is_empty() => {
                    let start = range.start.checked_sub(1).map_or(0, |r| src_ends.end(r));
                    let base = bytes.len();
                    bytes.extend_from_slice(&src[start..src_ends.end(range.end - 1)]);
                    for r in range {
                        ends.push(base + (src_ends.end(r) - start));
                    }
                    return Ok(());
                }
                _ => {}
            }
        }
        for row in 0..column.len() {
            self.push_column_row(column, row)?;
        }
        Ok(())
    }

    /** Recover a short verified period after joining separately selected string blocks. */
    pub fn find_string_cycle(&mut self) {
        if self.ty != DataType::String || self.string_cycles().is_some() {
            return;
        }
        let Data::Strings { ends, bytes } = &self.data else {
            return;
        };
        let rows = ends.len();
        if rows < 32 {
            return;
        }
        for period in 1..=64.min(rows / 2) {
            let span = ends.end(period - 1);
            if bytes[span..] != bytes[..bytes.len() - span] {
                continue;
            }
            if (period..rows).all(|row| ends.end(row) - ends.end(row - period) == span) {
                self.cycles.clear();
                self.cycles.push(StringCycle {
                    start: 0,
                    end: rows,
                    period,
                });
                return;
            }
        }
    }

    /** Whether a validity-only read can supply typed default values underneath the flags. */
    pub fn supports_null_map(&self) -> bool {
        matches!(&self.data, Data::Nullable { inner, .. } if with_numeric!(&**inner, _values, true, false))
    }

    /** Append a checked validity stream and placeholders for unobserved numeric values. */
    pub fn append_null_map(&mut self, flags: &[u8]) -> Result<()> {
        let Data::Nullable { inner, nulls } = &mut self.data else {
            return Err(Error::internal("expected a nullable numeric column"));
        };
        if flags.iter().any(|&flag| flag > 1) {
            return Err(corrupt("invalid null map byte"));
        }
        with_numeric!(
            &mut **inner,
            values,
            values.resize(values.len() + flags.len(), Default::default()),
            return Err(Error::internal("expected a numeric null map"))
        );
        nulls.extend_from_slice(flags);
        Ok(())
    }

    /**
     * Append `rows` identical validity flags (`0` = non-NULL, `1` = NULL) and default
     * numeric placeholders without allocating or decompressing a byte slice.
     *
     * # Errors
     *
     * * `FORMAT_ERROR` if `flag > 1`.
     * * `INTERNAL_ERROR` if this buffer is not a nullable numeric column.
     */
    pub fn append_constant_null_map(&mut self, flag: u8, rows: usize) -> Result<()> {
        if flag > 1 {
            return Err(corrupt("invalid null map byte"));
        }
        let Data::Nullable { inner, nulls } = &mut self.data else {
            return Err(Error::internal("expected a nullable numeric column"));
        };
        with_numeric!(
            &mut **inner,
            values,
            values.resize(values.len() + rows, Default::default()),
            return Err(Error::internal("expected a numeric null map"))
        );
        nulls.resize(nulls.len() + rows, flag);
        Ok(())
    }

    /**
     * Expand a non-`LowCardinality` string dictionary buffer back into plain `Data::Strings`
     * before appending heterogeneous rows or raw stream bytes.
     */
    fn ensure_plain_strings(&mut self) {
        if self.low_cardinality || self.ty != DataType::String {
            return;
        }
        let Data::Dictionary { keys, codes, .. } = &self.data else {
            return;
        };
        let rows = codes.len();
        let mut ends = Offsets::U32(Vec::new());
        ends.reserve(rows);
        let mut bytes = Vec::new();
        for row in 0..rows {
            bytes.extend_from_slice(keys.bytes_of(codes.get(row)));
            ends.push(bytes.len());
        }
        self.data = Data::Strings { ends, bytes };
    }

    /** Fully verified repeating ranges for an unselected plain string column. */
    pub fn string_cycles(&self) -> Option<&[StringCycle]> {
        self.cycles
            .last()
            .filter(|cycle| cycle.end == self.len())
            .map(|_| self.cycles.as_slice())
    }

    /**
     * Append `rows` values generated from a part-verified repeating string `cycle` starting
     * at phase `first % cycle.len()`, recording the [`StringCycle`] metadata so downstream
     * filters and aggregators avoid scanning or re-hashing every repeated row.
     *
     * # Errors
     *
     * Returns `INTERNAL_ERROR` if the buffer is not a plain `DataType::String` column or if
     * `cycle` is empty when `rows > 0`.
     */
    pub fn append_string_cycle(
        &mut self,
        cycle: &[Vec<u8>],
        first: usize,
        rows: usize,
    ) -> Result<()> {
        if rows == 0 {
            return Ok(());
        }
        if self.ty != DataType::String || cycle.is_empty() {
            return Err(Error::internal(
                "expected a plain string column and non-empty cycle",
            ));
        }
        self.ensure_plain_strings();
        let start = self.len();
        let period = rows.min(cycle.len());
        let first = first % cycle.len();
        for i in 0..period {
            self.push_bytes(&cycle[(first + i) % cycle.len()])?;
        }
        let Data::Strings { ends, bytes } = &mut self.data else {
            return Err(Error::internal("expected plain string storage"));
        };
        if period < rows {
            let base = start.checked_sub(1).map_or(0, |row| ends.end(row));
            let byte_count = bytes.len() - base;
            let added = byte_count.saturating_mul(rows / period);
            if let Some(end) = bytes.len().checked_add(added) {
                bytes.reserve(added);
                ends.reserve(rows - period);
                if end > u32::MAX as usize
                    && let Offsets::U32(offsets) = ends
                {
                    *ends = Offsets::U64(offsets.iter().map(|&offset| u64::from(offset)).collect());
                }
            }
            let mut copied = period;
            while copied < rows {
                let shift = bytes.len() - base;
                let append = copied.min(rows - copied);
                let end = ends.end(start + append - 1);
                bytes.extend_from_within(base..end);
                macro_rules! repeat_ends {
                    ($offsets:expr, $ty:ty) => {{
                        let at = $offsets.len();
                        $offsets.extend_from_within(start..start + append);
                        for offset in &mut $offsets[at..] {
                            *offset += shift as $ty;
                        }
                    }};
                }
                match ends {
                    Offsets::U32(v) => repeat_ends!(v, u32),
                    Offsets::U64(v) => repeat_ends!(v, u64),
                }
                copied += append;
            }
        }
        if self.cycles.last().map_or(0, |cycle| cycle.end) == start {
            self.cycles.push(StringCycle {
                start,
                period,
                end: start + rows,
            });
        }
        Ok(())
    }

    /** Borrow the dense column storage without constructing per-row values. */
    pub fn view(&self) -> ColumnViewWithNulls<'_> {
        fn view<'a>(data: &'a Data, nulls: Option<&'a [u8]>) -> ColumnViewWithNulls<'a> {
            let values = match data {
                Data::UInt8(values) => ColumnView::UInt8(values),
                Data::UInt16(values) => ColumnView::UInt16(values),
                Data::UInt32(values) => ColumnView::UInt32(values),
                Data::UInt64(values) => ColumnView::UInt64(values),
                Data::Int8(values) => ColumnView::Int8(values),
                Data::Int16(values) => ColumnView::Int16(values),
                Data::Int32(values) => ColumnView::Int32(values),
                Data::Int64(values) => ColumnView::Int64(values),
                Data::UInt128(values) => ColumnView::UInt128(values),
                Data::Int128(values) => ColumnView::Int128(values),
                Data::Float32(values) => ColumnView::Float32(values),
                Data::Float64(values) => ColumnView::Float64(values),
                Data::Fixed {
                    ty, width, bytes, ..
                } => ColumnView::Fixed {
                    ty,
                    width: *width,
                    bytes,
                },
                Data::Strings { ends, bytes } => ColumnView::Strings {
                    ends: ends.view(),
                    bytes,
                },
                Data::Bitmaps { ends, bytes } => ColumnView::Bitmaps {
                    ends: ends.view(),
                    bytes,
                },
                Data::Nullable { inner, .. } => return view(inner, nulls),
                Data::Dictionary {
                    keys,
                    codes,
                    nullable,
                    ..
                } => ColumnView::Dictionary {
                    keys: Box::new(view(keys, None).values),
                    codes: match codes {
                        Codes::U8(values) => CodesView::U8(values),
                        Codes::U16(values) => CodesView::U16(values),
                        Codes::U32(values) => CodesView::U32(values),
                        Codes::U64(values) => CodesView::U64(values),
                    },
                    nullable: *nullable,
                },
                Data::Values(values) => ColumnView::Values(values),
            };
            ColumnViewWithNulls { values, nulls }
        }
        let nulls = match &self.data {
            Data::Nullable { nulls, .. } => Some(nulls.as_slice()),
            _ => None,
        };
        view(&self.data, nulls)
    }

    /** The number of rows. */
    pub fn len(&self) -> usize {
        self.data.len()
    }

    /** Whether the buffer holds no row. */
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /** Remove every row, keeping the memory for the next ones. */
    pub fn clear(&mut self) {
        self.cycles.clear();
        if !self.low_cardinality && matches!(self.data, Data::Dictionary { .. }) {
            self.data = Data::Strings {
                ends: Offsets::U32(Vec::new()),
                bytes: Vec::new(),
            };
        } else {
            self.data.truncate(0);
        }
    }

    /** Reserve storage for at least `additional` more rows. */
    pub fn reserve(&mut self, additional: usize) {
        self.data.reserve(additional);
    }

    /**
     * The accounted bytes for these rows built as one column, using the padded layout
     * in [`bytes`](crate::bytes). MemoryStore table caps use this value. The model differs
     * from the buffer's actual allocation: buffers keep no padding, and
     * [`shrink_to_fit`](ColumnBuffer::shrink_to_fit) frees capacity beyond their rows.
     *
     * # Examples
     *
     * ```
     * use coordinator_columns::ColumnBuffer;
     * use coordinator_types::{DataType, Value};
     *
     * # fn main() -> coordinator_types::Result<()> {
     * let mut column = ColumnBuffer::new(&DataType::String);
     * column.push(Value::string("abc"))?;
     * // The bytes (3 + 127 → 256) and 64-bit ends (8 + 128 → 256).
     * assert_eq!(column.allocated_bytes(), 512);
     * # Ok(())
     * # }
     * ```
     */
    pub fn allocated_bytes(&self) -> u64 {
        self.data
            .allocated_bytes(held_type(&self.ty, self.low_cardinality))
    }

    /**
     * Free the memory the buffer holds past its rows: for a buffer that is done growing
     * and is kept, such as a block of a table held in memory.
     */
    pub fn shrink_to_fit(&mut self) {
        self.data.shrink_to_fit();
    }

    /** Keep the first `rows` rows, removing the rest; nothing changes when it holds no more. */
    pub fn truncate(&mut self, rows: usize) {
        if rows < self.len() {
            self.cycles.clear();
            self.data.truncate(rows);
        }
    }

    /**
     * Append `value`, a value of the column's type.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` when `value` is not one of the column's type (a NULL in a column
     * that is not `Nullable` included): the values come typed from the statement, so an
     * engine bug. The buffer is then as it was.
     */
    pub fn push(&mut self, value: Value) -> Result<()> {
        self.ensure_plain_strings();
        self.data
            .push(held_type(&self.ty, self.low_cardinality), value)
    }

    /** Append the type's default under NULL, or a default row for a non-nullable type. */
    pub fn push_default(&mut self) {
        self.ensure_plain_strings();
        let ty = held_type(&self.ty, self.low_cardinality).clone();
        self.data.push_default(&ty);
    }

    /** Append an unsigned integer without constructing a [`Value`]. */
    pub fn push_u64(&mut self, value: u64) -> Result<()> {
        if self.low_cardinality {
            return self.push(Value::UInt64(value));
        }
        self.data.push_u64(value)
    }

    /** Append a signed integer without constructing a [`Value`]. */
    pub fn push_i64(&mut self, value: i64) -> Result<()> {
        if self.low_cardinality {
            return self.push(Value::Int64(value));
        }
        self.data.push_i64(value)
    }

    /** Append a floating-point number without constructing a [`Value`]. */
    pub fn push_f64(&mut self, value: f64) -> Result<()> {
        if self.low_cardinality {
            return self.push(Value::Float64(value));
        }
        let ty = self.ty.clone();
        self.data.push_f64(&ty, value)
    }

    /** Append string bytes without constructing a [`Value`]. */
    pub fn push_bytes(&mut self, value: &[u8]) -> Result<()> {
        match &mut self.data {
            Data::Fixed {
                ty: DataType::FixedString(_),
                width,
                bytes,
                ..
            } if value.len() == *width => {
                bytes.extend_from_slice(value);
                return Ok(());
            }
            Data::Nullable { nulls, inner } => {
                if let Data::Fixed {
                    ty: DataType::FixedString(_),
                    width,
                    bytes,
                    ..
                } = inner.as_mut()
                    && value.len() == *width
                {
                    bytes.extend_from_slice(value);
                    nulls.push(0);
                    return Ok(());
                }
            }
            _ => {}
        }
        if self.low_cardinality {
            return self.push(Value::String(value.into()));
        }
        self.ensure_plain_strings();
        self.data.push_parts([value])
    }

    /** Append a concatenation as one string without an intermediate row buffer. */
    pub fn push_parts<'s>(&mut self, parts: impl IntoIterator<Item = &'s [u8]>) -> Result<()> {
        if self.low_cardinality {
            let mut bytes = Vec::new();
            for part in parts {
                bytes.extend_from_slice(part);
            }
            return self.push(Value::String(bytes.into()));
        }
        self.ensure_plain_strings();
        self.data.push_parts(parts)
    }

    /** Append one selected row without constructing a [`Value`]. */
    pub fn push_column_row(&mut self, column: &crate::Column, row: usize) -> Result<()> {
        if let Some((values, selection)) = column.buffer() {
            return self.push_from(values, selection.source_row(row));
        }
        self.push(column.value(row)?)
    }

    /**
     * Append row `row` of `other`, copying its physical representation. A non-nullable
     * source may be copied into the inner representation of a nullable destination.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` when `other` holds a column of another type.
     *
     * # Panics
     *
     * When `row` is not a row of `other`.
     */
    pub fn push_from(&mut self, other: &ColumnBuffer, row: usize) -> Result<()> {
        if self.low_cardinality != other.low_cardinality {
            return Err(Error::internal(format!(
                "a row of a {} column copied to a {} column",
                other.ty, self.ty
            )));
        }
        if !self.low_cardinality && matches!(self.data, Data::Dictionary { .. }) {
            self.ensure_plain_strings();
        }
        self.data.push_from(&other.data, row)
    }

    /** Keep only `rows` in their given order, preserving the physical column representation. */
    pub fn retain(&mut self, rows: &[u32]) -> Result<()> {
        let mut compact = ColumnBuffer::new(&self.ty);
        compact.reserve(rows.len());
        if self.low_cardinality {
            compact
                .data
                .append_codes(&self.data, rows.iter().map(|&row| row as usize))?;
        } else {
            for &row in rows {
                compact.push_from(self, row as usize)?;
            }
        }
        *self = compact;
        Ok(())
    }

    /**
     * Row `row` as a [`Value`].
     *
     * # Errors
     *
     * `FORMAT_ERROR` for the bytes of a value the type does not have, which only a value
     * pushed against its type's contract holds (a `Bool` of 2).
     *
     * # Panics
     *
     * When `row` is not a row of the buffer.
     */
    pub fn value(&self, row: usize) -> Result<Value> {
        self.data
            .value(held_type(&self.ty, self.low_cardinality), row)
    }

    /**
     * Compare row `row` with row `other_row` of `other`, a buffer of the same type, in
     * the type's ascending order: as `compare_values` orders their values under the
     * binary collation, with NULL and NaN placed by `nulls`. Strings compare by their
     * bytes and integers by their numbers, without a [`Value`].
     *
     * # Panics
     *
     * When a row is not one of its buffer.
     */
    pub fn compare_at(
        &self,
        row: usize,
        other: &ColumnBuffer,
        other_row: usize,
        nulls: NullOrder,
    ) -> Ordering {
        self.data.compare_at(
            held_type(&self.ty, self.low_cardinality),
            row,
            &other.data,
            other_row,
            nulls,
        )
    }

    /**
     * Append one granule, the rows `rows` in that order, to the streams `outs`: one
     * buffer per stream of [`streams`](crate::streams), in its order. The bytes are those
     * [`encode_streams`](crate::encode_streams) writes for the rows' values.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` when `outs` is not one buffer per stream, or a row of a column held
     * as values is not one of the type. On an error, the streams may hold part of the
     * granule.
     *
     * # Panics
     *
     * When a row is not one of the buffer.
     */
    pub fn encode_streams(&self, rows: &[u32], outs: &mut [Vec<u8>]) -> Result<()> {
        if outs.len() != streams::count(&self.ty) {
            return Err(crate::stream_count(&self.ty, outs.len()));
        }
        if self.low_cardinality {
            if !rows.is_empty() {
                self.encode_low_cardinality(rows, &mut outs[0]);
            }
            return Ok(());
        }
        match &self.data {
            Data::Values(values) => {
                let values: Vec<&Value> = rows.iter().map(|&row| &values[row as usize]).collect();
                streams::encode(&self.ty, &values, &mut outs.iter_mut())
            }
            Data::Nullable { nulls, inner } => {
                outs[0].extend(rows.iter().map(|&row| nulls[row as usize]));
                inner.write_plain(rows, &mut outs[1]);
                Ok(())
            }
            plain => {
                plain.write_plain(rows, &mut outs[0]);
                Ok(())
            }
        }
    }

    /**
     * Write the `LowCardinality` column of `rows` (at least one) to `out`: the key
     * version, the granule's dictionary, and each row's slot, as `low_cardinality` writes
     * the column of their values. Keys are told apart by their bytes, which tells values
     * apart as their equality does.
     */
    fn encode_low_cardinality(&self, rows: &[u32], out: &mut Vec<u8>) {
        if let Data::Dictionary { keys, codes, .. } = &self.data {
            let all = rows.len() == self.len()
                && rows
                    .iter()
                    .enumerate()
                    .all(|(row, &source)| source as usize == row);
            if !all {
                let mut compact = ColumnBuffer::new(&self.ty);
                compact.reserve(rows.len());
                compact
                    .data
                    .append_codes(&self.data, rows.iter().map(|&r| r as usize))
                    .expect("dictionary row types match");
                let compact_rows = (0..compact.len() as u32).collect::<Vec<_>>();
                compact.encode_low_cardinality(&compact_rows, out);
                return;
            }
            let indexes = (0..codes.len())
                .map(|row| codes.get(row))
                .collect::<Vec<_>>();
            low_cardinality::write_prefix(out);
            let width = low_cardinality::write_keys_header(&indexes, keys.len(), out);
            let strings = matches!(**keys, Data::Strings { .. });
            for row in 0..keys.len() {
                let key = keys.bytes_of(row);
                if strings {
                    write_var_uint(key.len() as u64, out);
                }
                out.extend_from_slice(key);
            }
            low_cardinality::write_indexes(width, &indexes, out);
            return;
        }
        let (nulls, keys_data) = match &self.data {
            Data::Nullable { nulls, inner } => (Some(nulls), &**inner),
            data => (None, data),
        };
        let key_type = nullable_inner(held_type(&self.ty, self.low_cardinality));
        let mut default = Vec::new();
        write_value(key_type, &key_type.default_value(), &mut default)
            .expect("a plain type's default encodes");
        let default = default.as_slice();
        // Slot 0 holds NULL in a nullable dictionary (written as the default value), the
        // default value comes next, then the other values in order of first appearance.
        let mut keys: Vec<&[u8]> = Vec::new();
        if nulls.is_some() {
            keys.push(default);
        }
        let mut slots: HashMap<&[u8], usize> = HashMap::new();
        slots.insert(default, keys.len());
        keys.push(default);
        let mut indexes = Vec::with_capacity(rows.len());
        for &row in rows {
            let row = row as usize;
            let slot = if nulls.is_some_and(|nulls| nulls[row] != 0) {
                0
            } else {
                let bytes = keys_data.bytes_of(row);
                *slots.entry(bytes).or_insert_with(|| {
                    keys.push(bytes);
                    keys.len() - 1
                })
            };
            indexes.push(slot);
        }
        low_cardinality::write_prefix(out);
        let width = low_cardinality::write_keys_header(&indexes, keys.len(), out);
        let strings = matches!(keys_data, Data::Strings { .. });
        for key in keys {
            if strings {
                write_var_uint(key.len() as u64, out);
            }
            out.extend_from_slice(key);
        }
        low_cardinality::write_indexes(width, &indexes, out);
    }

    /**
     * Read one granule of `rows` rows from the streams `inputs` (one per stream of
     * [`streams`](crate::streams), in its order, each starting at the granule), advancing
     * each past the granule, and append its rows.
     *
     * # Errors
     *
     * * `FORMAT_ERROR` - a stream ends inside the granule or holds what no granule of the
     *   type is (as [`read_streams`](crate::read_streams)).
     * * `INTERNAL_ERROR` - `inputs` is not one slice per stream.
     *
     * On an error the buffer is as it was.
     */
    pub fn read_streams(&mut self, rows: usize, inputs: &mut [&[u8]]) -> Result<()> {
        if inputs.len() != streams::count(&self.ty) {
            return Err(crate::stream_count(&self.ty, inputs.len()));
        }
        self.ensure_plain_strings();
        let start = self.len();
        if self.ty == DataType::String && rows >= 32 && self.read_repeated_strings(inputs[0], rows)
        {
            inputs[0] = &[];
            return Ok(());
        }
        let read = self.read_granule(rows, inputs);
        if read.is_err() {
            self.data.truncate(start);
        }
        read
    }

    /** Append a checked packed range directly into a native column of matching
     * width. Other representations use the ordinary stream reader. */
    pub fn read_packed_range(
        &mut self,
        rows: usize,
        bytes: &[u8],
        header: &coordinator_blocks::BlockHeader,
        range: std::ops::Range<usize>,
    ) -> Result<bool> {
        if !cfg!(target_endian = "little")
            || rows.checked_mul(self.data.width()) != Some(range.len())
        {
            return Ok(false);
        }
        match &mut self.data {
            Data::UInt32(v) => coordinator_blocks::read_progression(bytes, header, range, v),
            Data::Int32(v) => coordinator_blocks::read_progression(bytes, header, range, v),
            Data::UInt64(v) => coordinator_blocks::read_progression(bytes, header, range, v),
            Data::Int64(v) => coordinator_blocks::read_progression(bytes, header, range, v),
            Data::Float64(v) => coordinator_blocks::read_progression(bytes, header, range, v),
            _ => Ok(false),
        }
    }

    /** Append the unique period of one plain string granule. Return its physical row
     * count, so callers can address every logical row without expanding the period. */
    pub fn read_string_period(&mut self, rows: usize, input: &mut &[u8]) -> Result<usize> {
        if self.ty != DataType::String {
            return Err(Error::internal("expected a plain string column"));
        }
        self.ensure_plain_strings();
        let start = self.len();
        if let Some(period) = self.decode_string_period(input, rows) {
            *input = &[];
            return Ok(period);
        }
        if let Err(error) = self.data.read_plain(&self.ty, rows, input) {
            self.data.truncate(start);
            return Err(error);
        }
        Ok(rows)
    }

    fn decode_string_period(&mut self, encoded: &[u8], rows: usize) -> Option<usize> {
        let (period, span) = string_period(encoded, rows);
        if period == rows {
            return None;
        }
        let start = self.len();
        let mut prefix = &encoded[..span];
        // Equal byte ranges can start mid-value. The ordinary decoder has to
        // consume the entire period at exactly the corresponding row boundary.
        if self.data.read_plain(&self.ty, period, &mut prefix).is_ok() && prefix.is_empty() {
            Some(period)
        } else {
            self.data.truncate(start);
            None
        }
    }

    /** Decode one verified period and append the remaining copies, preserving byte boundaries. */
    fn read_repeated_strings(&mut self, encoded: &[u8], rows: usize) -> bool {
        let start = self.len();
        if let Some(period) = self.decode_string_period(encoded, rows) {
            let Data::Strings { ends, bytes } = &mut self.data else {
                unreachable!()
            };
            let base = start.checked_sub(1).map_or(0, |row| ends.end(row));
            let byte_count = bytes.len() - base;
            let added = byte_count * (rows / period - 1);
            if let Some(end) = bytes.len().checked_add(added) {
                bytes.reserve(added);
                ends.reserve(rows - period);
                if end > u32::MAX as usize
                    && let Offsets::U32(offsets) = ends
                {
                    *ends = Offsets::U64(offsets.iter().map(|&offset| u64::from(offset)).collect());
                }
                let mut copied = period;
                while copied < rows {
                    let shift = bytes.len() - base;
                    let append = copied.min(rows - copied);
                    let end = ends.end(start + append - 1);
                    bytes.extend_from_within(base..end);
                    macro_rules! repeat_ends {
                        ($offsets:expr, $ty:ty) => {{
                            let at = $offsets.len();
                            $offsets.extend_from_within(start..start + append);
                            for offset in &mut $offsets[at..] {
                                *offset += shift as $ty;
                            }
                        }};
                    }
                    match ends {
                        Offsets::U32(v) => repeat_ends!(v, u32),
                        Offsets::U64(v) => repeat_ends!(v, u64),
                    }
                    copied += append;
                }
                if self.cycles.last().map_or(0, |cycle| cycle.end) == start {
                    self.cycles.push(StringCycle {
                        start,
                        period,
                        end: start + rows,
                    });
                }
                return true;
            }
            self.data.truncate(start);
        }
        false
    }

    /** [`read_streams`](ColumnBuffer::read_streams), leaving what it read on an error. */
    fn read_granule(&mut self, rows: usize, inputs: &mut [&[u8]]) -> Result<()> {
        if self.low_cardinality {
            if rows > 0 {
                low_cardinality::read_prefix(&mut inputs[0])?;
                self.read_low_cardinality(rows, &mut inputs[0])?;
            }
            return Ok(());
        }
        let ty = &self.ty;
        match &mut self.data {
            Data::Values(values) => streams::read(ty, rows, &mut inputs.iter_mut(), values),
            Data::Nullable { nulls, inner } => {
                let map = take(&mut inputs[0], rows)?;
                if let Some(flag) = map.iter().find(|&&flag| flag > 1) {
                    return Err(corrupt(format!("null map byte {flag}")));
                }
                nulls.extend_from_slice(map);
                inner.read_plain(nullable_inner(ty), rows, &mut inputs[1])
            }
            plain => plain.read_plain(ty, rows, &mut inputs[0]),
        }
    }

    /** Read the data of `rows` rows of a `LowCardinality` column, its prefix read. */
    fn read_low_cardinality(&mut self, rows: usize, input: &mut &[u8]) -> Result<()> {
        if !self.is_empty() {
            let mut extra = ColumnBuffer::new(&self.ty);
            extra.read_low_cardinality(rows, input)?;
            self.reserve(rows);
            self.data.append_codes(&extra.data, 0..rows)?;
            return Ok(());
        }
        let key_type = held_type(&self.ty, self.low_cardinality).clone();
        let mut previous: Option<ColumnBuffer> = None;
        low_cardinality::read_granules(
            rows,
            input,
            self,
            |chunk, count, input| {
                // A single wire column can replace its dictionary between groups of rows.
                // Keep the common one-dictionary case in the destination's own buffers.
                if !chunk.is_empty() {
                    if let Some(merged) = &mut previous {
                        merged.data.append_codes(&chunk.data, 0..chunk.len())?;
                        chunk.clear();
                    } else {
                        previous = Some(std::mem::replace(chunk, ColumnBuffer::new(&chunk.ty)));
                    }
                }
                let Data::Dictionary { keys, .. } = &mut chunk.data else {
                    return Err(Error::internal(
                        "a LowCardinality buffer without dictionary storage",
                    ));
                };
                keys.truncate(0);
                keys.read_plain(nullable_inner(&key_type), count, input)
            },
            |chunk, index| {
                let Data::Dictionary { codes, .. } = &mut chunk.data else {
                    return Err(Error::internal(
                        "a LowCardinality buffer without dictionary storage",
                    ));
                };
                codes.push(index);
                Ok(())
            },
        )?;
        if let Some(mut merged) = previous {
            merged.data.append_codes(&self.data, 0..self.len())?;
            *self = merged;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_types::ErrorCode;

    fn ty(name: &str) -> DataType {
        DataType::from_name(name).unwrap()
    }

    /** A xorshift generator: the cases are the same on every run. */
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }
    }

    /**
     * A pool of values of `t`, its default and duplicates included: the values a fixed
     * width's random bytes, all zeros, and all ones decode to, short strings, and NULL
     * for a nullable type.
     */
    fn pool(t: &DataType, rng: &mut Rng) -> Vec<Value> {
        let held = match t {
            DataType::SimpleAggregateFunction(sig) => &sig.args[0],
            t => t,
        };
        let held = match held {
            DataType::LowCardinality(inner) => &**inner,
            t => t,
        };
        let (nullable, plain) = match held {
            DataType::Nullable(inner) => (true, &**inner),
            t => (false, t),
        };
        let mut values = vec![plain.default_value()];
        if nullable {
            values.push(Value::Null);
        }
        match (plain, fixed_size(plain)) {
            (DataType::String, _) => {
                values.extend(["a", "b", "ab", "", "ba", "\u{e9}"].map(Value::string));
            }
            (DataType::Array(_), _) => {
                values.push(Value::Array(Box::new([Value::Int64(1), Value::Int64(-2)])));
                values.push(Value::Array(Box::new([])));
                values.push(Value::Array(Box::new([Value::Int64(1)])));
            }
            (DataType::Tuple(_), _) => {
                values.push(Value::Tuple(Box::new([
                    Value::Int64(-1),
                    Value::string("x"),
                ])));
                values.push(Value::Tuple(Box::new([Value::Int64(3), Value::string("")])));
            }
            (_, Some(width)) => {
                let mut candidates = vec![vec![0u8; width], vec![0xff; width]];
                for _ in 0..40 {
                    candidates.push((0..width).map(|_| rng.next() as u8).collect());
                }
                for bytes in candidates {
                    if let Ok(value) = read_value(plain, &mut &bytes[..]) {
                        values.push(value);
                    }
                }
            }
            _ => panic!("no pool for {t}"),
        }
        values
    }

    const TYPES: &[&str] = &[
        "UInt8",
        "UInt16",
        "UInt32",
        "UInt64",
        "Int8",
        "Int16",
        "Int32",
        "Int64",
        "Bool",
        "Float16",
        "Float32",
        "Float64",
        "BFloat16",
        "Date",
        "Date32",
        "DateTime",
        "DateTime64(3)",
        "Time",
        "Decimal(9, 2)",
        "Decimal(18, 4)",
        "Decimal(38, 2)",
        "Decimal(76, 3)",
        "UUID",
        "IPv4",
        "IPv6",
        "Enum8('a' = -1, 'b' = 5)",
        "Enum16('x' = 300, 'y' = -2)",
        "FixedString(3)",
        "Int128",
        "UInt128",
        "Int256",
        "UInt256",
        "String",
        "Nullable(Int32)",
        "Nullable(String)",
        "Nullable(Float64)",
        "Nullable(Enum8('a' = 1, 'b' = 2))",
        "LowCardinality(String)",
        "LowCardinality(Nullable(String))",
        "LowCardinality(UInt32)",
        "LowCardinality(Nullable(Float64))",
        "LowCardinality(FixedString(2))",
        "SimpleAggregateFunction(sum, UInt64)",
        "SimpleAggregateFunction(anyLast, LowCardinality(Nullable(String)))",
        "Array(Int32)",
        "Tuple(Int8, String)",
    ];

    /** Rows of each type in a buffer: as the values encode, read back, copy, and compare. */
    #[test]
    fn a_buffer_is_its_values() {
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        for name in TYPES {
            let t = ty(name);
            let pool = pool(&t, &mut rng);
            for rows in [0, 1, 7, 300] {
                let values: Vec<Value> = (0..rows)
                    .map(|_| pool[rng.below(pool.len())].clone())
                    .collect();
                let mut column = ColumnBuffer::new(&t);
                for value in &values {
                    column
                        .push(value.clone())
                        .unwrap_or_else(|e| panic!("{name}: {e}"));
                }
                assert_eq!(column.len(), rows, "{name}");
                for (row, value) in values.iter().enumerate() {
                    assert_eq!(&column.value(row).unwrap(), value, "{name} row {row}");
                }

                // Any order of the rows encodes as the values in that order.
                let mut order: Vec<u32> = (0..rows as u32).collect();
                for i in (1..order.len()).rev() {
                    order.swap(i, rng.below(i + 1));
                }
                let count = crate::streams(&t).len();
                let mut outs = vec![Vec::new(); count];
                column.encode_streams(&order, &mut outs).unwrap();
                let mut want = vec![Vec::new(); count];
                crate::encode_streams(&t, order.iter().map(|&r| &values[r as usize]), &mut want)
                    .unwrap();
                assert_eq!(outs, want, "{name}, {rows} rows");

                // The granule reads back after another one.
                let mut back = ColumnBuffer::new(&t);
                back.push(pool[0].clone()).unwrap();
                let mut inputs: Vec<&[u8]> = outs.iter().map(Vec::as_slice).collect();
                back.read_streams(rows, &mut inputs)
                    .unwrap_or_else(|e| panic!("{name}: {e}"));
                assert!(
                    inputs.iter().all(|input| input.is_empty()),
                    "{name}: the granule is read whole"
                );
                assert_eq!(back.len(), rows + 1);
                for (at, &row) in order.iter().enumerate() {
                    assert_eq!(
                        back.value(at + 1).unwrap(),
                        values[row as usize],
                        "{name} row {at}"
                    );
                }

                // Copied rows are the rows.
                let mut copy = ColumnBuffer::new(&t);
                for &row in &order {
                    copy.push_from(&column, row as usize).unwrap();
                }
                for (at, &row) in order.iter().enumerate() {
                    assert_eq!(
                        copy.value(at).unwrap(),
                        values[row as usize],
                        "{name} copied row {at}"
                    );
                }

                // Rows compare as their values do, in either buffer.
                let compared_type = held_type(&t, false);
                for _ in 0..rows.min(100) {
                    let (a, b) = (rng.below(rows), rng.below(rows));
                    for nulls in [NullOrder::Greatest, NullOrder::Least] {
                        let want = compare_values(
                            compared_type,
                            &values[a],
                            &values[b],
                            nulls,
                            Collation::Binary,
                        );
                        assert_eq!(
                            column.compare_at(a, &column, b, nulls),
                            want,
                            "{name}: {:?} vs {:?}",
                            values[a],
                            values[b]
                        );
                        let at = order.iter().position(|&r| r as usize == b).unwrap();
                        assert_eq!(
                            column.compare_at(a, &copy, at, nulls),
                            want,
                            "{name}: across buffers"
                        );
                    }
                }

                column.clear();
                assert!(column.is_empty());
            }
        }
    }

    #[test]
    fn plain_types_are_held_as_bytes() {
        let held = |name: &str| match ColumnBuffer::new(&ty(name)) {
            ColumnBuffer {
                data: Data::Values(_),
                ..
            } => "values",
            ColumnBuffer {
                low_cardinality: true,
                ..
            } => "dictionary",
            _ => "bytes",
        };
        for name in [
            "Int64",
            "String",
            "Nullable(String)",
            "FixedString(4)",
            "UUID",
            "SimpleAggregateFunction(max, Int8)",
        ] {
            assert_eq!(held(name), "bytes", "{name}");
        }
        for name in ["LowCardinality(String)", "LowCardinality(Nullable(UInt8))"] {
            assert_eq!(held(name), "dictionary", "{name}");
        }
        for name in [
            "Array(String)",
            "Tuple(Int8, Int8)",
            "Point",
            "Nullable(Nothing)",
            "Map(String, Int8)",
            "Dynamic",
        ] {
            assert_eq!(held(name), "values", "{name}");
        }
    }

    #[test]
    fn native_views_and_wide_offsets() {
        let mut numbers = ColumnBuffer::new(&DataType::UInt64);
        numbers.push_u64(7).unwrap();
        numbers.push_u64(9).unwrap();
        let view = numbers.view();
        assert!(matches!(view.values, ColumnView::UInt64(values) if values == [7, 9]));
        assert_eq!(view.as_u64(1), Some(9));

        let mut offsets = Offsets::default();
        offsets.push(3);
        offsets.push(usize::MAX);
        assert!(matches!(offsets, Offsets::U64(_)));
        assert_eq!(offsets.end(0), 3);
        assert_eq!(offsets.end(1), usize::MAX);
    }

    #[test]
    fn a_value_of_another_type_is_an_engine_bug() {
        for (name, value) in [
            ("Int64", Value::Null),
            ("Int64", Value::string("1")),
            ("String", Value::Int64(1)),
            ("FixedString(2)", Value::string("abc")),
            ("Nullable(String)", Value::UInt64(1)),
            ("LowCardinality(String)", Value::Null),
        ] {
            let mut column = ColumnBuffer::new(&ty(name));
            column.push(ty(name).default_value()).unwrap();
            let err = column.push(value).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::InternalError, "{name}");
            assert_eq!(column.len(), 1, "{name}: the buffer is as it was");
        }
        let (a, b) = (
            ColumnBuffer::new(&ty("String")),
            ColumnBuffer::new(&ty("LowCardinality(String)")),
        );
        let mut c = a.clone();
        let mut b = b;
        b.push(Value::string("x")).unwrap();
        assert_eq!(
            c.push_from(&b, 0).unwrap_err().error_code(),
            ErrorCode::InternalError
        );
        let mut outs = vec![Vec::new(); 2];
        assert_eq!(
            a.encode_streams(&[], &mut outs).unwrap_err().error_code(),
            ErrorCode::InternalError
        );
        assert_eq!(
            c.read_streams(0, &mut [&[][..], &[][..]])
                .unwrap_err()
                .error_code(),
            ErrorCode::InternalError
        );
    }

    #[test]
    fn damaged_granules_are_format_errors_and_leave_the_buffer() {
        for (name, rows, streams) in [
            ("Bool", 2, vec![vec![1u8, 2]]),
            ("Enum8('a' = 1)", 1, vec![vec![3]]),
            ("Int32", 2, vec![vec![0; 7]]),
            ("String", 2, vec![vec![1, b'a', 5, b'b']]),
            ("String", 3, vec![vec![0, 0]]),
            ("Nullable(UInt8)", 2, vec![vec![0, 2], vec![1, 1]]),
            ("Nullable(UInt8)", 2, vec![vec![0, 0], vec![1]]),
            (
                "LowCardinality(String)",
                1,
                vec![vec![2, 0, 0, 0, 0, 0, 0, 0]],
            ),
            (
                "LowCardinality(String)",
                1,
                vec![
                    [1u64, 0x600, 1, 0, 1]
                        .iter()
                        .flat_map(|v| v.to_le_bytes())
                        .collect(),
                ],
            ),
        ] {
            let t = ty(name);
            let mut column = ColumnBuffer::new(&t);
            column.push(t.default_value()).unwrap();
            let mut inputs: Vec<&[u8]> = streams.iter().map(Vec::as_slice).collect();
            let err = column.read_streams(rows, &mut inputs).unwrap_err();
            assert_eq!(err.error_code(), ErrorCode::FormatError, "{name}: {err}");
            assert_eq!(column.len(), 1, "{name}: the buffer is as it was");
            assert_eq!(column.value(0).unwrap(), t.default_value(), "{name}");
        }
    }

    #[test]
    fn dictionary_remaps_wide_codes_and_separates_null_from_empty() {
        let ty = ty("LowCardinality(Nullable(String))");
        let mut combined = ColumnBuffer::new(&ty);
        let mut expected = Vec::new();
        let mut wire = Vec::new();
        for start in [0, 200] {
            let mut source = ColumnBuffer::new(&ty);
            let values = [Value::Null, Value::string("")].into_iter().chain(
                (start..start + 300)
                    .rev()
                    .map(|i| Value::string(i.to_string())),
            );
            for value in values {
                source.push(value.clone()).unwrap();
                expected.push(value);
            }
            let order = (0..source.len() as u32).collect::<Vec<_>>();
            let mut encoded = vec![Vec::new()];
            source.encode_streams(&order, &mut encoded).unwrap();
            if wire.is_empty() {
                wire.extend_from_slice(&encoded[0]);
            } else {
                let mut group = encoded[0].as_slice();
                low_cardinality::read_prefix(&mut group).unwrap();
                wire.extend_from_slice(group);
            }
            combined
                .read_streams(order.len(), &mut [&encoded[0][..]])
                .unwrap();
        }
        let mut replaced = ColumnBuffer::new(&ty);
        replaced
            .read_streams(expected.len(), &mut [&wire[..]])
            .unwrap();
        for (row, value) in expected.into_iter().enumerate() {
            assert_eq!(replaced.value(row).unwrap(), value);
            assert_eq!(combined.value(row).unwrap(), value);
        }
        combined.clear();
        combined.push(Value::string("")).unwrap();
        combined.push(Value::Null).unwrap();
        combined.truncate(1);
        combined.push(Value::string("next")).unwrap();
        assert_eq!(combined.value(0).unwrap(), Value::string(""));
        assert_eq!(combined.value(1).unwrap(), Value::string("next"));
    }

    #[test]
    fn appending_dictionary_granules_preserves_existing_codes() {
        let ty = ty("LowCardinality(String)");
        let mut combined = ColumnBuffer::new(&ty);
        for values in [
            vec![Value::string("a"), Value::string("b")],
            vec![Value::string("c"), Value::string("a")],
        ] {
            let mut source = ColumnBuffer::new(&ty);
            for value in &values {
                source.push(value.clone()).unwrap();
            }
            let rows = (0..values.len() as u32).collect::<Vec<_>>();
            let mut encoded = vec![Vec::new()];
            source.encode_streams(&rows, &mut encoded).unwrap();
            combined
                .read_streams(values.len(), &mut [&encoded[0][..]])
                .unwrap();
        }
        let actual = (0..combined.len())
            .map(|row| combined.value(row).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            actual,
            vec![
                Value::string("a"),
                Value::string("b"),
                Value::string("c"),
                Value::string("a"),
            ]
        );
    }

    #[test]
    fn codes_push_promotes_directly_across_multiple_widths_without_truncation() {
        let mut codes = Codes::new();
        codes.push(7);
        codes.push(100_000);
        assert_eq!(codes.get(0), 7);
        assert_eq!(codes.get(1), 100_000);

        let mut wide_codes = Codes::new();
        wide_codes.push(3);
        let big = (u32::MAX as usize) + 42;
        wide_codes.push(big);
        assert_eq!(wide_codes.get(0), 3);
        assert_eq!(wide_codes.get(1), big);
    }
}
