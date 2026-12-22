use std::sync::Arc;

use coordinator_columns::{Block, BlockSchema, Column, ColumnBuffer, ColumnView};
use coordinator_types::{DataType, Result};

use crate::BlockCursor;
use crate::memory::Reservation;
use crate::runtime::Runtime;

use super::set_reservation;

/**
 * Low-cardinality string column accumulator for window inputs.
 *
 * Encodes up to `DICT_CAP` distinct strings as compact `u8` (≤ 256) or `u16` (≤ 4096) codes,
 * avoiding 20× per-row byte/offset overhead on categorical partition keys such as `event_type`.
 * Transparently expands to a plain `DataType::String` buffer if cardinality exceeds `DICT_CAP`.
 */
struct StringDictBuilder {
    keys: ColumnBuffer,
    short: hashbrown::HashMap<u128, u16>,
    long: hashbrown::HashMap<Box<[u8]>, u16>,
    codes_u8: Vec<u8>,
    codes_u16: Vec<u16>,
    wide: bool,
    index_bytes: u64,
}

const WINDOW_STRING_DICT_CAP: usize = 4096;

#[inline]
pub(super) fn pack_short_window_string(bytes: &[u8]) -> Option<u128> {
    if bytes.len() > 15 {
        return None;
    }
    let mut buf = [0u8; 16];
    buf[0] = bytes.len() as u8;
    buf[1..1 + bytes.len()].copy_from_slice(bytes);
    Some(u128::from_le_bytes(buf))
}

impl StringDictBuilder {
    fn new() -> Self {
        Self {
            keys: ColumnBuffer::new(&DataType::String),
            short: hashbrown::HashMap::new(),
            long: hashbrown::HashMap::new(),
            codes_u8: Vec::new(),
            codes_u16: Vec::new(),
            wide: false,
            index_bytes: 0,
        }
    }

    fn tracked_bytes(&self) -> u64 {
        let codes_bytes = if self.wide {
            (self.codes_u16.capacity() * size_of::<u16>()) as u64
        } else {
            self.codes_u8.capacity() as u64
        };
        codes_bytes + self.keys.allocated_bytes() + self.index_bytes
    }

    #[inline]
    fn intern(&mut self, bytes: &[u8]) -> Option<u16> {
        if let Some(packed) = pack_short_window_string(bytes) {
            if let Some(&id) = self.short.get(&packed) {
                return Some(id);
            }
            if self.keys.len() >= WINDOW_STRING_DICT_CAP {
                return None;
            }
            let id = self.keys.len() as u16;
            self.keys.push_bytes(bytes).ok()?;
            self.short.insert(packed, id);
            self.index_bytes += size_of::<(u128, u16)>() as u64;
            return Some(id);
        }
        if let Some(&id) = self.long.get(bytes) {
            return Some(id);
        }
        if self.keys.len() >= WINDOW_STRING_DICT_CAP {
            return None;
        }
        let id = self.keys.len() as u16;
        self.keys.push_bytes(bytes).ok()?;
        self.long.insert(Box::from(bytes), id);
        self.index_bytes += (bytes.len() + size_of::<(Box<[u8]>, u16)>()) as u64;
        Some(id)
    }

    #[inline]
    fn push_code(&mut self, id: u16) {
        if !self.wide {
            if id <= u8::MAX as u16 {
                self.codes_u8.push(id as u8);
                return;
            }
            self.codes_u16.reserve(self.codes_u8.len() + 1);
            self.codes_u16
                .extend(self.codes_u8.drain(..).map(u16::from));
            self.codes_u8.shrink_to_fit();
            self.wide = true;
        }
        self.codes_u16.push(id);
    }

    /** Append a non-null string column; returns `false` if cardinality exceeded `DICT_CAP`. */
    fn try_extend(&mut self, column: &Column) -> bool {
        let len = column.len();
        if self.wide {
            self.codes_u16.reserve(len);
        } else {
            self.codes_u8.reserve(len);
        }
        // Fast path for verified periodic string columns: intern each distinct phase once
        // per block instead of hashing every row.
        let mut overflowed = false;
        if let Ok(Some(ids)) = column.map_string_cycles(|_, bytes| {
            if overflowed {
                return Ok(0u16);
            }
            match self.intern(bytes) {
                Some(id) => Ok(id),
                None => {
                    overflowed = true;
                    Ok(0u16)
                }
            }
        }) {
            if overflowed {
                return false;
            }
            if !self.wide && self.keys.len() <= 256 {
                self.codes_u8.extend(ids.into_iter().map(|id| id as u8));
            } else {
                for id in ids {
                    self.push_code(id);
                }
            }
            return true;
        }
        if let Some((buf, sel)) = column.buffer() {
            let view = buf.view();
            if view.nulls.is_some() {
                return false;
            }
            if let ColumnView::Strings { ends, bytes } = view.values {
                for row in 0..len {
                    let src = sel.source_row(row);
                    let lo = if src == 0 { 0 } else { ends.end(src - 1) };
                    let slice = &bytes[lo..ends.end(src)];
                    let Some(id) = self.intern(slice) else {
                        return false;
                    };
                    self.push_code(id);
                }
                return true;
            }
        }
        let read = column.string_reader();
        for row in 0..len {
            let Some(slice) = read(row) else {
                return false;
            };
            let Some(id) = self.intern(slice) else {
                return false;
            };
            self.push_code(id);
        }
        true
    }

    fn expand_to_plain(self) -> Result<ColumnBuffer> {
        let count = if self.wide {
            self.codes_u16.len()
        } else {
            self.codes_u8.len()
        };
        let mut out = ColumnBuffer::new(&DataType::String);
        out.reserve(count);
        let keys_col = Column::new(Arc::new(self.keys));
        let read = keys_col.string_reader();
        if self.wide {
            for id in self.codes_u16 {
                out.push_bytes(read(id as usize).expect("dict key"))?;
            }
        } else {
            for id in self.codes_u8 {
                out.push_bytes(read(id as usize).expect("dict key"))?;
            }
        }
        Ok(out)
    }

    fn finish(self) -> Column {
        let buf = if self.wide {
            ColumnBuffer::from_string_dict_u16(self.keys, self.codes_u16)
        } else {
            ColumnBuffer::from_string_dict_u8(self.keys, self.codes_u8)
        };
        Column::new(Arc::new(buf))
    }
}

enum WindowColAccum {
    Absent,
    Plain(ColumnBuffer),
    StringDict(StringDictBuilder),
}

impl WindowColAccum {
    fn new(ty: &DataType) -> Self {
        if *ty == DataType::String {
            Self::StringDict(StringDictBuilder::new())
        } else {
            Self::Plain(ColumnBuffer::new(ty))
        }
    }

    fn tracked_bytes(&self) -> u64 {
        match self {
            Self::Absent => 0,
            Self::Plain(buf) => buf.allocated_bytes(),
            Self::StringDict(dict) => dict.tracked_bytes(),
        }
    }

    fn extend(
        &mut self,
        ty: &DataType,
        col: Option<&Column>,
        rows: usize,
        prev_rows: usize,
    ) -> Result<()> {
        if matches!(self, Self::Absent) {
            if col.is_none() {
                return Ok(());
            }
            let mut next = Self::new(ty);
            if prev_rows > 0 {
                match &mut next {
                    Self::Plain(buf) => {
                        for _ in 0..prev_rows {
                            buf.push_default();
                        }
                    }
                    Self::StringDict(dict) => {
                        let id = dict.intern(b"").expect("empty string fits in fresh dict");
                        for _ in 0..prev_rows {
                            dict.push_code(id);
                        }
                    }
                    Self::Absent => unreachable!(),
                }
            }
            *self = next;
        }
        match self {
            Self::Absent => unreachable!(),
            Self::Plain(buf) => {
                if let Some(column) = col {
                    buf.extend_column(column)?;
                } else {
                    for _ in 0..rows {
                        buf.push_default();
                    }
                }
            }
            Self::StringDict(dict) => {
                if let Some(column) = col {
                    let prev_len = if dict.wide {
                        dict.codes_u16.len()
                    } else {
                        dict.codes_u8.len()
                    };
                    if !dict.try_extend(column) {
                        // Roll back partial block codes, expand to plain, and re-append.
                        if dict.wide {
                            dict.codes_u16.truncate(prev_len);
                        } else {
                            dict.codes_u8.truncate(prev_len);
                        }
                        let owned = match std::mem::replace(self, Self::Absent) {
                            Self::StringDict(d) => d,
                            _ => unreachable!(),
                        };
                        let mut plain = owned.expand_to_plain()?;
                        plain.extend_column(column)?;
                        *self = Self::Plain(plain);
                    }
                } else {
                    let Some(id) = dict.intern(b"") else {
                        let owned = match std::mem::replace(self, Self::Absent) {
                            Self::StringDict(d) => d,
                            _ => unreachable!(),
                        };
                        let mut plain = owned.expand_to_plain()?;
                        for _ in 0..rows {
                            plain.push_default();
                        }
                        *self = Self::Plain(plain);
                        return Ok(());
                    };
                    for _ in 0..rows {
                        dict.push_code(id);
                    }
                }
            }
        }
        Ok(())
    }

    fn finish(self) -> Option<Column> {
        match self {
            Self::Absent => None,
            Self::Plain(mut buf) => {
                buf.find_string_cycle();
                Some(Column::new(Arc::new(buf)))
            }
            Self::StringDict(dict) => Some(dict.finish()),
        }
    }
}

/**
 * Stream input blocks directly into contiguous column buffers (compressing low-cardinality
 * `String` columns into compact dictionaries) without buffering an intermediate `Vec<Block>`.
 */
pub(super) fn accumulate_window_input(
    input: &mut dyn BlockCursor,
    schema: Arc<BlockSchema>,
    rt: &mut Runtime,
    held: &mut Reservation,
) -> Result<Option<Block>> {
    let mut first: Option<Block> = None;
    let mut second: Option<Block> = None;
    while let Some(block) = input.next_block(rt)? {
        rt.check_deadline()?;
        if block.rows() == 0 {
            continue;
        }
        if first.is_none() {
            first = Some(block);
        } else {
            second = Some(block);
            break;
        }
    }
    let Some(first) = first else {
        return Ok(None);
    };
    let Some(second) = second else {
        set_reservation(held, first.allocated_bytes())?;
        return Ok(Some(first));
    };

    let width = schema.len();
    let mut accums: Vec<WindowColAccum> = (0..width).map(|_| WindowColAccum::Absent).collect();
    let mut total_rows = 0usize;
    let mut ingest_block = |block: &Block, held: &mut Reservation| -> Result<()> {
        let rows = block.rows();
        for (i, acc) in accums.iter_mut().enumerate() {
            acc.extend(
                &schema.types()[i],
                block.columns()[i].as_ref(),
                rows,
                total_rows,
            )?;
        }
        total_rows += rows;
        let bytes: u64 = accums.iter().map(WindowColAccum::tracked_bytes).sum();
        set_reservation(held, bytes)?;
        Ok(())
    };
    ingest_block(&first, held)?;
    drop(first);
    ingest_block(&second, held)?;
    drop(second);
    while let Some(block) = input.next_block(rt)? {
        rt.check_deadline()?;
        if block.rows() == 0 {
            continue;
        }
        ingest_block(&block, held)?;
    }

    let columns = accums.into_iter().map(WindowColAccum::finish).collect();
    let all_rows = Block::new(schema, columns, total_rows)?;
    set_reservation(held, all_rows.allocated_bytes())?;
    Ok(Some(all_rows))
}
