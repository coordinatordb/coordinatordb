use std::ops::Range;
use std::sync::Arc;

use coordinator_types::{DataType, Error, Result, Row, Value, value_bytes};

use crate::ColumnBuffer;

/** The rows of a source column visible through a zero-copy selection. */
#[derive(Debug, Clone)]
pub enum RowSelection {
    All,
    Range { start: u32, end: u32 },
    Indices(RowIndices),
}

/** Row addresses can be stored explicitly or as repeated contiguous ranges.
 * Materialize a repeated mapping only when a consumer actually indexes its rows. */
#[derive(Clone, Debug)]
pub enum RowIndices {
    Dense(Arc<[u32]>),
    Repeated(Arc<RepeatedRows>),
}

#[derive(Debug)]
pub struct RepeatedRows {
    ranges: Box<[(Range<u32>, usize)]>,
    len: usize,
    indices: std::sync::OnceLock<Box<[u32]>>,
    regular: Option<RegularRanges>,
}

/** A fixed number of logical rows repeats one power-of-two physical range.
 * The last range may end in a partial repetition. */
#[derive(Debug)]
struct RegularRanges {
    first: usize,
    logical_shift: u32,
    physical_shift: u32,
}

impl RegularRanges {
    fn from_ranges(ranges: &[(Range<u32>, usize)]) -> Option<Self> {
        let (head, count) = ranges.first()?;
        let physical = head.len();
        let logical = physical.checked_mul(*count)?;
        if !physical.is_power_of_two() || !logical.is_power_of_two() {
            return None;
        }
        let first = head.start as usize;
        let mut at = 0usize;
        for (range, count) in ranges {
            let end = at.checked_add(range.len().checked_mul(*count)?)?;
            if range.start as usize != first + (at / logical) * physical
                || !at.is_multiple_of(physical)
                || range.len() > physical
                || (range.len() < physical && *count != 1)
                || end - at > logical - at % logical
            {
                return None;
            }
            at = end;
        }
        Some(Self {
            first,
            logical_shift: logical.trailing_zeros(),
            physical_shift: physical.trailing_zeros(),
        })
    }

    #[inline]
    fn source_row(&self, row: usize) -> usize {
        self.first
            + ((row >> self.logical_shift) << self.physical_shift)
            + (row & ((1 << self.physical_shift) - 1))
    }
}

impl RowIndices {
    /** The exact physical ranges and their multiplicities, when known. */
    pub fn repeated_ranges(&self) -> Option<&[(Range<u32>, usize)]> {
        match self {
            Self::Repeated(rows) => Some(&rows.ranges),
            Self::Dense(_) => None,
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Dense(rows) => rows.len(),
            Self::Repeated(rows) => rows.len,
        }
    }
}

impl std::ops::Deref for RowIndices {
    type Target = [u32];
    fn deref(&self) -> &[u32] {
        match self {
            Self::Dense(rows) => rows,
            Self::Repeated(rows) => rows.indices.get_or_init(|| {
                let mut out = Vec::with_capacity(rows.len);
                for (range, count) in &rows.ranges {
                    for _ in 0..*count {
                        out.extend(range.clone());
                    }
                }
                out.into_boxed_slice()
            }),
        }
    }
}

impl RowSelection {
    pub fn all() -> Self {
        Self::All
    }

    pub fn range(range: Range<u32>) -> Self {
        if range.is_empty() {
            return Self::Indices(RowIndices::Dense(Arc::from([])));
        }
        Self::Range {
            start: range.start,
            end: range.end,
        }
    }

    pub fn indices(indices: impl Into<Arc<[u32]>>) -> Self {
        let indices = indices.into();
        if indices.is_empty() {
            Self::Indices(RowIndices::Dense(Arc::from([])))
        } else {
            Self::Indices(RowIndices::Dense(indices))
        }
    }

    /** Read each physical range consecutively the specified number of times. */
    pub fn repeated(ranges: Vec<(Range<u32>, usize)>) -> Self {
        if ranges.iter().all(|(_, count)| *count == 1)
            && ranges.first().is_some_and(|(range, _)| range.start == 0)
            && ranges
                .windows(2)
                .all(|pair| pair[0].0.end == pair[1].0.start)
            && let Some((last, _)) = ranges.last()
        {
            return Self::range(0..last.end);
        }
        let len = ranges
            .iter()
            .map(|(range, count)| range.len() * count)
            .sum();
        let regular = RegularRanges::from_ranges(&ranges);
        Self::Indices(RowIndices::Repeated(Arc::new(RepeatedRows {
            regular,
            ranges: ranges.into_boxed_slice(),
            len,
            indices: Default::default(),
        })))
    }

    pub fn len(&self, source_rows: usize) -> usize {
        match self {
            Self::All => source_rows,
            Self::Range { start, end } => end.saturating_sub(*start) as usize,
            Self::Indices(indices) => indices.len(),
        }
    }

    /** The selected contiguous physical values, if this selection has no row indirection. */
    pub fn contiguous<'a, T>(&self, values: &'a [T]) -> Option<&'a [T]> {
        match self {
            Self::All => Some(values),
            Self::Range { start, end } => Some(&values[*start as usize..*end as usize]),
            Self::Indices(_) => None,
        }
    }

    #[inline]
    pub fn source_row(&self, row: usize) -> usize {
        match self {
            Self::All => row,
            Self::Range { start, .. } => *start as usize + row,
            Self::Indices(indices) => {
                if let RowIndices::Repeated(rows) = indices
                    && let Some(regular) = rows.regular.as_ref()
                {
                    assert!(row < rows.len);
                    return regular.source_row(row);
                }
                indices[row] as usize
            }
        }
    }

    pub fn slice(&self, range: Range<usize>, source_rows: usize) -> Self {
        let selected = self.len(source_rows);
        assert!(range.start <= range.end && range.end <= selected);
        if range.start == 0 && range.end == selected {
            return self.clone();
        }
        match self {
            Self::All => Self::range(range.start as u32..range.end as u32),
            Self::Range { start, .. } => {
                Self::range(*start + range.start as u32..*start + range.end as u32)
            }
            Self::Indices(indices) => Self::indices(indices[range].to_vec()),
        }
    }

    pub fn select(&self, selection: &RowSelection, source_rows: usize) -> Self {
        match (self, selection) {
            (_, Self::All) => self.clone(),
            (Self::All, _) => selection.clone(),
            (_, Self::Range { start, end }) => {
                self.slice(*start as usize..*end as usize, source_rows)
            }
            (Self::Range { start: 0, .. }, _) => selection.clone(),
            (_, Self::Indices(rows)) if rows.is_empty() => selection.clone(),
            (Self::Range { start, .. }, Self::Indices(rows)) => {
                Self::indices(rows.iter().map(|&row| start + row).collect::<Vec<_>>())
            }
            (Self::Indices(source), Self::Indices(rows)) => {
                // Resolve a repeated address mapping once for the whole gather.
                let source: &[u32] = source;
                Self::indices(
                    rows.iter()
                        .map(|&row| source[row as usize])
                        .collect::<Vec<_>>(),
                )
            }
        }
    }
}

/** One immutable column, either materialized or repeated from one constant value. */
#[derive(Debug, Clone)]
pub enum Column {
    Buffer {
        values: Arc<ColumnBuffer>,
        selection: RowSelection,
    },
    Constant {
        ty: DataType,
        value: Value,
        rows: usize,
    },
}

fn truth_of(
    ty: &DataType,
    unsigned: Option<u64>,
    signed: Option<i64>,
    float: Option<f64>,
) -> Option<bool> {
    match ty.base() {
        DataType::Bool
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Date
        | DataType::DateTime(_)
        | DataType::IPv4 => unsigned.map(|value| value != 0),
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
        | DataType::Enum16(_) => signed.map(|value| value != 0),
        DataType::Decimal { precision, .. } if *precision <= 18 => signed.map(|value| value != 0),
        DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64 => {
            float.map(|value| value != 0.0)
        }
        _ => Some(true),
    }
}

impl Column {
    pub fn new(values: Arc<ColumnBuffer>) -> Self {
        Self::Buffer {
            values,
            selection: RowSelection::All,
        }
    }

    pub fn constant(ty: DataType, value: Value, rows: usize) -> Self {
        Self::Constant { ty, value, rows }
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Buffer { values, selection } => selection.len(values.len()),
            Self::Constant { rows, .. } => *rows,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn data_type(&self) -> &DataType {
        match self {
            Self::Buffer { values, .. } => values.data_type(),
            Self::Constant { ty, .. } => ty,
        }
    }

    pub fn value(&self, row: usize) -> Result<Value> {
        match self {
            Self::Buffer { values, selection } => values.value(selection.source_row(row)),
            Self::Constant { value, .. } => Ok(value.clone()),
        }
    }

    /** Read an unsigned integer without constructing a [`Value`]. */
    pub fn as_u64(&self, row: usize) -> Option<u64> {
        match self {
            Self::Buffer { values, selection } => values.unsigned_at(selection.source_row(row)),
            Self::Constant { value, .. } => value.as_u64(),
        }
    }

    /** Read a signed integer without constructing a [`Value`]. */
    pub fn as_i64(&self, row: usize) -> Option<i64> {
        match self {
            Self::Buffer { values, selection } => values.signed_at(selection.source_row(row)),
            Self::Constant { value, .. } => value.as_i64(),
        }
    }

    /** Read a floating-point number without constructing a [`Value`]. */
    pub fn as_f64(&self, row: usize) -> Option<f64> {
        match self {
            Self::Buffer { values, selection } => values.float_at(selection.source_row(row)),
            Self::Constant { value, .. } => value.as_f64(),
        }
    }

    /** Borrow string or fixed-width bytes without constructing a [`Value`]. */
    pub fn as_bytes(&self, row: usize) -> Option<&[u8]> {
        match self {
            Self::Buffer { values, selection } => values.bytes_at(selection.source_row(row)),
            Self::Constant { value, .. } => value.as_bytes(),
        }
    }

    /** Borrow a string accessor for a whole block, returning `None` for NULL or non-string rows. */
    pub fn string_reader<'a>(&'a self) -> impl Fn(usize) -> Option<&'a [u8]> + 'a {
        enum Reader<'a> {
            Strings {
                ends: crate::OffsetsView<'a>,
                bytes: &'a [u8],
                nulls: Option<&'a [u8]>,
                selection: &'a RowSelection,
            },
            Fixed {
                width: usize,
                bytes: &'a [u8],
                nulls: Option<&'a [u8]>,
                selection: &'a RowSelection,
            },
            DictStrings {
                ends: crate::OffsetsView<'a>,
                bytes: &'a [u8],
                codes: crate::CodesView<'a>,
                nullable: bool,
                selection: &'a RowSelection,
            },
            DictFixed {
                width: usize,
                bytes: &'a [u8],
                codes: crate::CodesView<'a>,
                nullable: bool,
                selection: &'a RowSelection,
            },
            Constant(Option<&'a [u8]>),
            None,
        }

        let reader = if !self.data_type().base().is_string_or_fixed_string() {
            Reader::None
        } else if let Some((buffer, selection)) = self.buffer() {
            let view = buffer.view();
            match view.values {
                crate::ColumnView::Strings { ends, bytes } => Reader::Strings {
                    ends,
                    bytes,
                    nulls: view.nulls,
                    selection,
                },
                crate::ColumnView::Fixed { width, bytes, .. } => Reader::Fixed {
                    width,
                    bytes,
                    nulls: view.nulls,
                    selection,
                },
                crate::ColumnView::Dictionary {
                    keys,
                    codes,
                    nullable,
                } => match *keys {
                    crate::ColumnView::Strings { ends, bytes } => Reader::DictStrings {
                        ends,
                        bytes,
                        codes,
                        nullable,
                        selection,
                    },
                    crate::ColumnView::Fixed { width, bytes, .. } => Reader::DictFixed {
                        width,
                        bytes,
                        codes,
                        nullable,
                        selection,
                    },
                    _ => Reader::None,
                },
                _ => Reader::None,
            }
        } else {
            Reader::Constant(self.constant_value().and_then(Value::as_bytes))
        };

        move |row| match reader {
            Reader::Strings {
                ends,
                bytes,
                nulls,
                selection,
            } => {
                let i = selection.source_row(row);
                if nulls.is_some_and(|n| n[i] != 0) {
                    return None;
                }
                let lo = if i == 0 { 0 } else { ends.end(i - 1) };
                Some(&bytes[lo..ends.end(i)])
            }
            Reader::Fixed {
                width,
                bytes,
                nulls,
                selection,
            } => {
                let i = selection.source_row(row);
                if nulls.is_some_and(|n| n[i] != 0) {
                    return None;
                }
                Some(&bytes[i * width..(i + 1) * width])
            }
            Reader::DictStrings {
                ends,
                bytes,
                codes,
                nullable,
                selection,
            } => {
                let code = codes.get(selection.source_row(row));
                if nullable && code == 0 {
                    return None;
                }
                let lo = if code == 0 { 0 } else { ends.end(code - 1) };
                Some(&bytes[lo..ends.end(code)])
            }
            Reader::DictFixed {
                width,
                bytes,
                codes,
                nullable,
                selection,
            } => {
                let code = codes.get(selection.source_row(row));
                if nullable && code == 0 {
                    return None;
                }
                Some(&bytes[code * width..(code + 1) * width])
            }
            Reader::Constant(value) => value,
            Reader::None => None,
        }
    }

    /** Map verified repeating strings once per phase. The callback receives the
     * first visible row for each phase, even when a gather reorders or repeats rows. */
    pub fn map_string_cycles<T: Copy>(
        &self,
        mut map: impl FnMut(usize, &[u8]) -> Result<T>,
    ) -> Result<Option<Vec<T>>> {
        let Some((buffer, selection)) = self.buffer() else {
            return Ok(None);
        };
        if matches!(
            buffer.data_type(),
            DataType::String | DataType::FixedString(_)
        ) && let RowSelection::Indices(indices) = selection
            && let Some(ranges) = indices.repeated_ranges()
        {
            let mut out = Vec::with_capacity(indices.len());
            let view = buffer.view();
            for (range, repeats) in ranges {
                if *repeats == 0 || range.is_empty() {
                    continue;
                }
                let start = out.len();
                for row in range.clone() {
                    out.push(map(
                        out.len(),
                        view.as_bytes(row as usize).expect("string input"),
                    )?);
                }
                let count = range.len() * repeats;
                while out.len() - start < count {
                    let copied = out.len() - start;
                    out.extend_from_within(start..start + copied.min(count - copied));
                }
            }
            return Ok(Some(out));
        }
        // A scalar transform can return a small table of strings with one index per
        // output row. Evaluate only the referenced entries, in first-appearance order.
        if let RowSelection::Indices(indices) = selection
            && matches!(
                buffer.data_type(),
                DataType::String | DataType::FixedString(_)
            )
            && buffer.len() <= indices.len() / 4
        {
            let mut memo = vec![None; buffer.len()];
            let view = buffer.view();
            let mut output = Vec::with_capacity(indices.len());
            for (row, &index) in indices.iter().enumerate() {
                let slot = &mut memo[index as usize];
                let value = match *slot {
                    Some(value) => value,
                    None => {
                        let value =
                            map(row, view.as_bytes(index as usize).expect("binary string"))?;
                        *slot = Some(value);
                        value
                    }
                };
                output.push(value);
            }
            return Ok(Some(output));
        }
        // A compact dictionary-encoded string column evaluates each referenced entry
        // at most once, in first-appearance order across the visible selection.
        let view = buffer.view();
        if view.nulls.is_none()
            && let crate::ColumnView::Dictionary {
                ref keys,
                codes,
                nullable: false,
            } = view.values
            && let crate::ColumnView::Strings { ends, bytes } = **keys
        {
            let dict_len = match ends {
                crate::OffsetsView::U32(v) => v.len(),
                crate::OffsetsView::U64(v) => v.len(),
            };
            let len = selection.len(buffer.len());
            if dict_len <= len / 4 || dict_len <= 256 {
                let mut memo: Vec<Option<T>> = vec![None; dict_len];
                let mut output = Vec::with_capacity(len);
                for row in 0..len {
                    let src = selection.source_row(row);
                    let code = codes.get(src);
                    let value = match memo[code] {
                        Some(v) => v,
                        None => {
                            let lo = if code == 0 { 0 } else { ends.end(code - 1) };
                            let v = map(row, &bytes[lo..ends.end(code)])?;
                            memo[code] = Some(v);
                            v
                        }
                    };
                    output.push(value);
                }
                return Ok(Some(output));
            }
        }
        let Some(cycles) = buffer.string_cycles() else {
            return Ok(None);
        };
        let range = match selection {
            RowSelection::All => 0..buffer.len(),
            RowSelection::Range { start, end } => *start as usize..*end as usize,
            RowSelection::Indices(indices) => {
                let mut phases = 0usize;
                let offsets: Vec<_> = cycles
                    .iter()
                    .map(|cycle| {
                        let start = phases;
                        phases += cycle.period;
                        start
                    })
                    .collect();
                if phases > indices.len() / 2 {
                    return Ok(None);
                }
                fn gather<T: Copy>(
                    rows: &[u32],
                    phases: usize,
                    mut phase: impl FnMut(usize) -> usize,
                    mut map: impl FnMut(usize, usize) -> Result<T>,
                ) -> Result<Vec<T>> {
                    let mut memo = vec![None; phases];
                    let mut output = Vec::with_capacity(rows.len());
                    for (row, &source) in rows.iter().enumerate() {
                        let source = source as usize;
                        let slot = &mut memo[phase(source)];
                        let value = match *slot {
                            Some(value) => value,
                            None => {
                                let value = map(row, source)?;
                                *slot = Some(value);
                                value
                            }
                        };
                        output.push(value);
                    }
                    Ok(output)
                }
                let view = buffer.view();
                let map = |row, source| {
                    map(
                        row,
                        view.values.as_bytes(source).expect("verified string cycle"),
                    )
                };
                let first = &cycles[0];
                let period = first.period;
                let width = first.end - first.start;
                // Regular granules use a shift for the cycle and a mask for its
                // phase. A filtered or reordered selection keeps its original order.
                if period.is_power_of_two()
                    && width.is_power_of_two()
                    && period <= width
                    && cycles.iter().enumerate().all(|(i, c)| {
                        c.start == i * width
                            && c.period == period
                            && (c.end - c.start == width
                                || (i + 1 == cycles.len() && c.end - c.start <= width))
                    })
                {
                    let shift = width.trailing_zeros();
                    let phase = |source| ((source >> shift) * period) + (source & (period - 1));
                    return gather(indices, phases, phase, map).map(Some);
                }
                let mut current = 0;
                let phase = |source| {
                    if source < cycles[current].start || source >= cycles[current].end {
                        current = cycles.partition_point(|cycle| cycle.end <= source);
                    }
                    let cycle = &cycles[current];
                    offsets[current] + (source - cycle.start) % cycle.period
                };
                return gather(indices, phases, phase, map).map(Some);
            }
        };
        let view = buffer.view();
        let mut result = Vec::with_capacity(range.len());
        for cycle in cycles {
            let start = cycle.start.max(range.start);
            let end = cycle.end.min(range.end);
            if start >= end {
                continue;
            }
            let base = result.len();
            let len = end - start;
            for i in start..start + len.min(cycle.period) {
                result.push(map(
                    i - range.start,
                    view.values.as_bytes(i).expect("verified string cycle"),
                )?);
            }
            while result.len() - base < len {
                let copied = result.len() - base;
                result.extend_from_within(base..base + copied.min(len - copied));
            }
        }
        Ok(Some(result))
    }

    /**
     * Collect row indices (`0..self.len()`) matching `pred` over verified repeating string cycles
     * or compact binary string dictionaries without allocating an intermediate `Vec<bool>`.
     *
     * Returns `Ok(None)` when the column does not carry a compact repeating/dictionary string layout.
     */
    pub fn filter_string_cycles(
        &self,
        mut pred: impl FnMut(&[u8]) -> Result<bool>,
    ) -> Result<Option<Vec<u32>>> {
        let Some((buffer, selection)) = self.buffer() else {
            return Ok(None);
        };
        let view = buffer.view();
        if view.nulls.is_none()
            && let crate::ColumnView::Dictionary {
                ref keys,
                codes,
                nullable: false,
            } = view.values
            && let crate::ColumnView::Strings { ends, bytes } = **keys
        {
            let dict_len = match ends {
                crate::OffsetsView::U32(v) => v.len(),
                crate::OffsetsView::U64(v) => v.len(),
            };
            let len = selection.len(buffer.len());
            if dict_len <= len / 4 || dict_len <= 256 {
                let mut memo: Vec<u8> = vec![0; dict_len]; // 0 = unseen, 1 = false, 2 = true
                let mut out = Vec::new();
                for row in 0..len {
                    let src = selection.source_row(row);
                    let code = codes.get(src);
                    let state = memo[code];
                    let hit = if state != 0 {
                        state == 2
                    } else {
                        let lo = if code == 0 { 0 } else { ends.end(code - 1) };
                        let ok = pred(&bytes[lo..ends.end(code)])?;
                        memo[code] = if ok { 2 } else { 1 };
                        ok
                    };
                    if hit {
                        out.push(row as u32);
                    }
                }
                return Ok(Some(out));
            }
        }
        let Some(cycles) = buffer.string_cycles() else {
            return Ok(None);
        };
        match selection {
            RowSelection::All | RowSelection::Range { .. } => {
                let range = match selection {
                    RowSelection::All => 0..buffer.len(),
                    RowSelection::Range { start, end } => *start as usize..*end as usize,
                    RowSelection::Indices(_) => unreachable!(),
                };
                let mut out = Vec::new();
                let mut good_offsets = Vec::new();
                for cycle in cycles {
                    let start = cycle.start.max(range.start);
                    let end = cycle.end.min(range.end);
                    if start >= end {
                        continue;
                    }
                    let len = end - start;
                    let period = cycle.period;
                    let check = len.min(period);
                    good_offsets.clear();
                    for off in 0..check {
                        let bytes = view
                            .values
                            .as_bytes(start + off)
                            .expect("verified string cycle");
                        if pred(bytes)? {
                            good_offsets.push(off);
                        }
                    }
                    if good_offsets.is_empty() {
                        continue;
                    }
                    let base_out = start - range.start;
                    if good_offsets.len() == check {
                        out.reserve(len);
                        for off in 0..len {
                            out.push((base_out + off) as u32);
                        }
                    } else {
                        out.reserve((len / period + 1) * good_offsets.len());
                        let mut pos = 0usize;
                        while pos < len {
                            for &off in &good_offsets {
                                let idx = pos + off;
                                if idx < len {
                                    out.push((base_out + idx) as u32);
                                }
                            }
                            pos += period;
                        }
                    }
                }
                Ok(Some(out))
            }
            RowSelection::Indices(_) => {
                Ok(self.map_string_cycles(|_, bytes| pred(bytes))?.map(|mask| {
                    mask.into_iter()
                        .enumerate()
                        .filter_map(|(row, keep)| keep.then_some(row as u32))
                        .collect()
                }))
            }
        }
    }

    /** Whether the selected row is NULL. */
    pub fn is_null(&self, row: usize) -> bool {
        match self {
            Self::Buffer { values, selection } => values.null_at(selection.source_row(row)),
            Self::Constant { value, .. } => value.is_null(),
        }
    }

    /** The SQL truth of a row, with NULL represented by `None`. */
    pub fn truth(&self, row: usize) -> Option<bool> {
        match self {
            Self::Buffer { values, selection } => {
                let row = selection.source_row(row);
                let view = values.view();
                if view.is_null(row) {
                    return None;
                }
                if view.nulls.is_none()
                    && matches!(values.data_type(), DataType::Bool | DataType::UInt8)
                    && let crate::ColumnView::UInt8(bytes) = &view.values
                {
                    return Some(bytes[row] != 0);
                }
                truth_of(
                    values.data_type(),
                    view.values.as_u64(row),
                    view.values.as_i64(row),
                    view.values.as_f64(row),
                )
            }
            Self::Constant { ty, value, .. } => {
                if value.is_null() {
                    return None;
                }
                truth_of(ty, value.as_u64(), value.as_i64(), value.as_f64())
            }
        }
    }

    /** Count TRUE rows without allocating an intermediate truth-mask vector. */
    pub fn count_true(&self) -> usize {
        if let Self::Buffer { values, selection } = self {
            let view = values.view();
            if let (Some(nulls), crate::ColumnView::UInt8(bytes)) = (view.nulls, &view.values) {
                if let (Some(nulls), Some(bytes)) =
                    (selection.contiguous(nulls), selection.contiguous(bytes))
                {
                    return nulls
                        .iter()
                        .zip(bytes)
                        .filter(|(flag, byte)| **flag == 0 && **byte != 0)
                        .count();
                }
                return (0..self.len())
                    .filter(|&row| {
                        let source = selection.source_row(row);
                        nulls[source] == 0 && bytes[source] != 0
                    })
                    .count();
            }
            if view.nulls.is_none()
                && let crate::ColumnView::UInt8(bytes) = view.values
            {
                return match selection {
                    RowSelection::All => bytes.iter().filter(|&&value| value != 0).count(),
                    RowSelection::Range { start, end } => bytes[*start as usize..*end as usize]
                        .iter()
                        .filter(|&&value| value != 0)
                        .count(),
                    RowSelection::Indices(indices) => indices
                        .iter()
                        .filter(|&&row| bytes[row as usize] != 0)
                        .count(),
                };
            }
        }
        (0..self.len())
            .filter(|&row| self.truth(row) == Some(true))
            .count()
    }

    /** Read a whole truth mask without recreating the buffer view for every row. */
    pub fn truths(&self) -> Vec<Option<bool>> {
        if let Self::Buffer { values, selection } = self {
            let view = values.view();
            if view.nulls.is_none()
                && let crate::ColumnView::UInt8(bytes) = view.values
            {
                return match selection {
                    RowSelection::All => bytes.iter().map(|value| Some(*value != 0)).collect(),
                    RowSelection::Range { start, end } => bytes[*start as usize..*end as usize]
                        .iter()
                        .map(|value| Some(*value != 0))
                        .collect(),
                    RowSelection::Indices(indices) => indices
                        .iter()
                        .map(|row| Some(bytes[*row as usize] != 0))
                        .collect(),
                };
            }
        }
        (0..self.len()).map(|row| self.truth(row)).collect()
    }

    /**
     * The selection of the rows whose SQL truth is TRUE, in this column's visible row
     * numbers: [`RowSelection::All`] when every row is TRUE, otherwise the TRUE rows'
     * indices. FALSE and NULL rows are left out. A dense byte predicate is read without
     * an intermediate `Option<bool>` per row.
     */
    pub fn true_selection(&self) -> RowSelection {
        let rows = self.len();
        if let Self::Constant { .. } = self {
            return if rows > 0 && self.truth(0) == Some(true) {
                RowSelection::All
            } else {
                RowSelection::range(0..0)
            };
        }
        if let Self::Buffer { values, selection } = self {
            let view = values.view();
            if let crate::ColumnView::UInt8(bytes) = view.values {
                if let Some(nulls) = view.nulls
                    && nulls.iter().any(|&flag| flag != 0)
                {
                    let visible = (0..rows)
                        .filter(|&row| {
                            let source = selection.source_row(row);
                            nulls[source] == 0 && bytes[source] != 0
                        })
                        .map(|row| row as u32)
                        .collect::<Vec<_>>();
                    return if visible.len() == rows {
                        RowSelection::All
                    } else {
                        RowSelection::indices(visible)
                    };
                }
                let mask = match selection {
                    RowSelection::All => bytes,
                    RowSelection::Range { start, end } => &bytes[*start as usize..*end as usize],
                    RowSelection::Indices(selected) => {
                        let indices = selected
                            .iter()
                            .enumerate()
                            .filter(|(_, source)| bytes[**source as usize] != 0)
                            .map(|(row, _)| row as u32)
                            .collect::<Vec<_>>();
                        return if indices.len() == rows {
                            RowSelection::All
                        } else {
                            RowSelection::indices(indices)
                        };
                    }
                };
                if mask.is_empty() || !mask.contains(&0) {
                    return RowSelection::All;
                }
                let Some(start) = mask.iter().position(|&byte| byte != 0) else {
                    return RowSelection::range(0..0);
                };
                let end = mask
                    .iter()
                    .rposition(|&byte| byte != 0)
                    .expect("the mask has a match")
                    + 1;
                let live = &mask[start..end];
                // Contiguous matches can share a range without allocating one address per row.
                if !live.contains(&0) {
                    return RowSelection::range(start as u32..end as u32);
                }
                let count = live.iter().filter(|&&byte| byte != 0).count();
                let (words, tail) = live.as_chunks::<8>();
                if words.len() >= 8 && count >= live.len() / 4 {
                    // Each byte mask selects an ordered list of lane offsets.
                    // Padding allows a full eight-lane store for every word.
                    const LANES: [[u8; 8]; 256] = {
                        let mut lanes = [[0; 8]; 256];
                        let mut mask = 0usize;
                        while mask < 256 {
                            let mut bits = mask;
                            let mut next = 0;
                            while bits != 0 {
                                lanes[mask][next] = bits.trailing_zeros() as u8;
                                bits &= bits - 1;
                                next += 1;
                            }
                            mask += 1;
                        }
                        lanes
                    };
                    let mut indices = vec![0; count + 8];
                    let mut next = 0;
                    for (group, word) in words.iter().enumerate() {
                        let bytes = u64::from_le_bytes(*word);
                        let low = 0x7f7f_7f7f_7f7f_7f7f;
                        let high = (((bytes & low) + low) | bytes) & !low;
                        let mask = ((high >> 7).wrapping_mul(0x0102_0408_1020_4080) >> 56) as u8;
                        let base = (start + group * 8) as u32;
                        let selected = LANES[usize::from(mask)].map(|lane| base + u32::from(lane));
                        indices[next..next + 8].copy_from_slice(&selected);
                        next += mask.count_ones() as usize;
                    }
                    let base = start + words.len() * 8;
                    indices.truncate(next);
                    indices.extend(
                        tail.iter()
                            .enumerate()
                            .filter_map(|(row, &byte)| (byte != 0).then_some((base + row) as u32)),
                    );
                    return RowSelection::indices(indices);
                }
                let mut indices = Vec::with_capacity(count);
                let mut base = start as u32;
                for word in words {
                    let bytes = u64::from_le_bytes(*word);
                    // The addition cannot carry between bytes. The high bit is set
                    // exactly for nonzero bytes, including noncanonical truth values.
                    let low = 0x7f7f_7f7f_7f7f_7f7f;
                    let mut mask = (((bytes & low) + low) | bytes) & !low;
                    while mask != 0 {
                        indices.push(base + mask.trailing_zeros() / 8);
                        mask &= mask - 1;
                    }
                    base += 8;
                }
                indices.extend(
                    tail.iter()
                        .enumerate()
                        .filter_map(|(row, &byte)| (byte != 0).then_some(base + row as u32)),
                );
                return RowSelection::indices(indices);
            }
        }
        let indices = (0..rows)
            .filter(|&row| self.truth(row) == Some(true))
            .map(|row| row as u32)
            .collect::<Vec<_>>();
        if indices.len() == rows {
            RowSelection::All
        } else {
            RowSelection::indices(indices)
        }
    }

    /** Compact a selection into an owned buffer without decoding its rows. */
    pub fn take(&self) -> Result<ColumnBuffer> {
        let mut output = ColumnBuffer::new(self.data_type());
        if let Self::Buffer { values, selection } = self {
            output.reserve(self.len());
            for row in 0..selection.len(values.len()) {
                output.push_from(values, selection.source_row(row))?;
            }
            return Ok(output);
        }
        for row in 0..self.len() {
            output.push(self.value(row)?)?;
        }
        Ok(output)
    }

    /** Approximate the owned allocation visible through this column. */
    pub fn allocated_bytes(&self) -> u64 {
        match self {
            Self::Buffer { values, selection } => {
                let source = values.len().max(1) as u64;
                values
                    .allocated_bytes()
                    .saturating_mul(selection.len(values.len()) as u64)
                    / source
            }
            Self::Constant { value, .. } => value_bytes(value) as u64,
        }
    }

    /**
     * Take ownership of a uniquely-held dense `Float64` buffer (`RowSelection::All` and
     * `Arc::strong_count == 1`) so expression evaluation can transform temporary results
     * in place without allocating a fresh vector.
     */
    pub fn into_unique_f64_vec(self) -> std::result::Result<Vec<f64>, Self> {
        match self {
            Self::Buffer {
                values,
                selection: RowSelection::All,
            } if values.is_plain_f64() => match Arc::try_unwrap(values) {
                Ok(buffer) => Ok(buffer.into_f64_vec().expect("plain Float64 buffer")),
                Err(values) => Err(Self::Buffer {
                    values,
                    selection: RowSelection::All,
                }),
            },
            other => Err(other),
        }
    }

    pub fn buffer(&self) -> Option<(&Arc<ColumnBuffer>, &RowSelection)> {
        match self {
            Self::Buffer { values, selection } => Some((values, selection)),
            Self::Constant { .. } => None,
        }
    }

    pub fn constant_value(&self) -> Option<&Value> {
        match self {
            Self::Constant { value, .. } => Some(value),
            Self::Buffer { .. } => None,
        }
    }

    pub fn selected(&self, selection: RowSelection) -> Self {
        match self {
            Self::Buffer {
                values,
                selection: current,
            } => {
                let selection = current.select(&selection, values.len());
                Self::Buffer {
                    values: Arc::clone(values),
                    selection,
                }
            }
            Self::Constant { ty, value, rows } => Self::Constant {
                ty: ty.clone(),
                value: value.clone(),
                rows: selection.len(*rows),
            },
        }
    }

    pub fn slice(&self, range: Range<usize>) -> Self {
        match self {
            Self::Buffer { values, selection } => Self::Buffer {
                values: Arc::clone(values),
                selection: selection.slice(range, values.len()),
            },
            Self::Constant { ty, value, .. } => Self::Constant {
                ty: ty.clone(),
                value: value.clone(),
                rows: range.len(),
            },
        }
    }

    pub fn materialize(&self) -> Result<ColumnBuffer> {
        match self {
            Self::Buffer {
                values,
                selection: RowSelection::All,
            } => Ok((**values).clone()),
            _ => self.take(),
        }
    }

    pub fn shares_buffer_with(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Buffer { values: left, .. }, Self::Buffer { values: right, .. }) => {
                Arc::ptr_eq(left, right)
            }
            _ => false,
        }
    }
}

/** The register types of a block. Missing columns retain their register number. */
#[derive(Debug, Clone)]
pub struct BlockSchema {
    types: Arc<[DataType]>,
}

impl BlockSchema {
    pub fn new(types: impl Into<Arc<[DataType]>>) -> Self {
        Self {
            types: types.into(),
        }
    }

    pub fn types(&self) -> &[DataType] {
        &self.types
    }

    pub fn len(&self) -> usize {
        self.types.len()
    }

    pub fn is_empty(&self) -> bool {
        self.types.is_empty()
    }
}

/** A bounded set of columnar rows addressed by plan register numbers. */
#[derive(Debug, Clone)]
pub struct Block {
    schema: Arc<BlockSchema>,
    columns: Arc<[Option<Column>]>,
    rows: usize,
    held: Vec<Arc<coordinator_memory::Reservation>>,
}

impl Block {
    pub fn new(
        schema: Arc<BlockSchema>,
        columns: Vec<Option<Column>>,
        rows: usize,
    ) -> Result<Self> {
        if rows > u32::MAX as usize {
            return Err(Error::new(
                coordinator_types::ErrorCode::SqlLimitExceeded,
                format!("Block row count {rows} exceeds the 32-bit block address limit"),
            ));
        }
        if columns.len() != schema.len() {
            return Err(Error::internal(format!(
                "block has {} columns for {} registers",
                columns.len(),
                schema.len()
            )));
        }
        for (register, column) in columns.iter().enumerate() {
            if let Some(column) = column {
                if column.len() != rows {
                    return Err(Error::internal(format!(
                        "block register {register} has {} rows instead of {rows}",
                        column.len()
                    )));
                }
                if column.data_type() != &schema.types[register] {
                    return Err(Error::internal(format!(
                        "block register {register} has type {} instead of {}",
                        column.data_type(),
                        schema.types[register]
                    )));
                }
            }
        }
        Ok(Self {
            schema,
            columns: columns.into(),
            rows,
            held: Vec::new(),
        })
    }

    pub fn from_rows(types: Arc<BlockSchema>, rows: Vec<Row>) -> Result<Self> {
        let row_count = rows.len();
        let mut buffers = types
            .types
            .iter()
            .map(ColumnBuffer::new)
            .collect::<Vec<_>>();
        for row in rows {
            if row.len() != types.len() {
                return Err(Error::internal("row width differs from block schema"));
            }
            for (buffer, value) in buffers.iter_mut().zip(row) {
                buffer.push(value)?;
            }
        }
        let columns = buffers
            .into_iter()
            .map(|buffer| Some(Column::new(Arc::new(buffer))))
            .collect();
        Self::new(types, columns, row_count)
    }

    pub fn schema(&self) -> &Arc<BlockSchema> {
        &self.schema
    }

    pub fn rows(&self) -> usize {
        self.rows
    }

    /** Attach query-owned memory that must live as long as this block or any of its clones. */
    pub fn with_reservation(mut self, reservation: coordinator_memory::Reservation) -> Self {
        self.held.push(Arc::new(reservation));
        self
    }

    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    pub fn columns(&self) -> &[Option<Column>] {
        &self.columns
    }

    pub fn column(&self, register: usize) -> Result<&Column> {
        self.columns
            .get(register)
            .and_then(Option::as_ref)
            .ok_or_else(|| {
                let available = self
                    .columns
                    .iter()
                    .enumerate()
                    .filter_map(|(index, column)| column.as_ref().map(|_| index))
                    .collect::<Vec<_>>();
                Error::internal(format!(
                    "block register {register} is not materialized; available registers: {available:?}"
                ))
            })
    }

    pub fn value(&self, register: usize, row: usize) -> Result<Value> {
        self.column(register)?.value(row)
    }

    pub fn row(&self, row: usize) -> Result<Row> {
        (0..self.schema.len())
            .map(|register| self.value(register, row))
            .collect()
    }

    pub fn fill_row(&self, row: usize, output: &mut [Value]) -> Result<()> {
        output.fill(Value::Null);
        for (register, column) in self.columns.iter().enumerate() {
            if let Some(column) = column {
                output[register] = column.value(row)?;
            }
        }
        Ok(())
    }

    pub fn estimated_bytes(&self) -> u64 {
        self.columns
            .iter()
            .flatten()
            .map(|column| match column {
                Column::Buffer { values, selection } => {
                    let source = values.len().max(1) as u64;
                    values
                        .allocated_bytes()
                        .saturating_mul(selection.len(values.len()) as u64)
                        / source
                }
                Column::Constant { value, rows, .. } => {
                    value_bytes(value).saturating_mul(*rows) as u64
                }
            })
            .sum()
    }

    /** Owned allocations retained by the block, excluding shared-block metadata. */
    pub fn allocated_bytes(&self) -> u64 {
        self.columns
            .iter()
            .flatten()
            .map(Column::allocated_bytes)
            .sum()
    }

    pub fn to_rows(&self) -> Result<Vec<Row>> {
        let mut rows = Vec::with_capacity(self.rows);
        for row in 0..self.rows {
            rows.push(self.row(row)?);
        }
        Ok(rows)
    }

    pub fn selected(&self, selection: RowSelection) -> Result<Self> {
        let rows = selection.len(self.rows);
        let columns = self
            .columns
            .iter()
            .map(|column| {
                column
                    .as_ref()
                    .map(|column| column.selected(selection.clone()))
            })
            .collect();
        Self::new(Arc::clone(&self.schema), columns, rows)
            .map_err(|error| error.with_context(format_args!("selecting block")))
            .map(|mut block| {
                block.held = self.held.clone();
                block
            })
    }

    pub fn slice(&self, range: Range<usize>) -> Result<Self> {
        let columns = self
            .columns
            .iter()
            .map(|column| column.as_ref().map(|column| column.slice(range.clone())))
            .collect();
        Self::new(Arc::clone(&self.schema), columns, range.len()).map(|mut block| {
            block.held = self.held.clone();
            block
        })
    }

    pub fn project(&self, schema: Arc<BlockSchema>, columns: Vec<Option<Column>>) -> Result<Self> {
        Self::new(schema, columns, self.rows)
            .map_err(|error| error.with_context(format_args!("projecting block")))
            .map(|mut block| {
                block.held = self.held.clone();
                block
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block() -> Block {
        Block::from_rows(
            Arc::new(BlockSchema::new(vec![DataType::UInt64, DataType::String])),
            vec![
                vec![Value::UInt64(1), Value::string("a")],
                vec![Value::UInt64(2), Value::string("b")],
                vec![Value::UInt64(3), Value::string("c")],
            ],
        )
        .unwrap()
    }

    #[test]
    fn selections_compose_without_copying_column_buffers() {
        let block = block();
        let source = block.column(0).unwrap();
        let selected = block
            .selected(RowSelection::indices(vec![0, 2]))
            .unwrap()
            .selected(RowSelection::indices(vec![1]))
            .unwrap();
        assert_eq!(selected.rows(), 1);
        assert_eq!(selected.value(0, 0).unwrap(), Value::UInt64(3));
        assert!(source.shares_buffer_with(selected.column(0).unwrap()));
    }

    #[test]
    fn ranges_slice_to_zero_rows() {
        let block = block().slice(1..3).unwrap();
        assert_eq!(block.rows(), 2);
        assert_eq!(block.value(1, 1).unwrap(), Value::string("c"));
        assert_eq!(block.slice(1..1).unwrap().rows(), 0);
    }

    #[test]
    fn absent_registers_fill_as_null() {
        let schema = Arc::new(BlockSchema::new(vec![DataType::UInt64, DataType::String]));
        let block = Block::new(
            Arc::clone(&schema),
            vec![
                None,
                Some(Column::constant(DataType::String, Value::string("x"), 2)),
            ],
            2,
        )
        .unwrap();
        let mut row = vec![Value::UInt64(1), Value::string("old")];
        block.fill_row(1, &mut row).unwrap();
        assert_eq!(row, vec![Value::Null, Value::string("x")]);
    }

    #[test]
    fn typed_accessors_return_none_for_null_rows() {
        let u64_ty = DataType::from_name("Nullable(UInt64)").unwrap();
        let mut u64_buf = ColumnBuffer::new(&u64_ty);
        u64_buf.push(Value::Null).unwrap();
        u64_buf.push(Value::UInt64(42)).unwrap();
        let u64_col = Column::new(Arc::new(u64_buf));
        assert_eq!(u64_col.as_u64(0), None);
        assert_eq!(u64_col.as_u64(1), Some(42));

        let lc_u64_ty = DataType::from_name("LowCardinality(Nullable(UInt64))").unwrap();
        let mut lc_u64_buf = ColumnBuffer::new(&lc_u64_ty);
        lc_u64_buf.push(Value::Null).unwrap();
        lc_u64_buf.push(Value::UInt64(7)).unwrap();
        let lc_u64_col = Column::new(Arc::new(lc_u64_buf));
        assert_eq!(lc_u64_col.as_u64(0), None);
        assert_eq!(lc_u64_col.as_u64(1), Some(7));

        let i64_ty = DataType::from_name("Nullable(Int64)").unwrap();
        let mut i64_buf = ColumnBuffer::new(&i64_ty);
        i64_buf.push(Value::Null).unwrap();
        i64_buf.push(Value::Int64(-9)).unwrap();
        let i64_col = Column::new(Arc::new(i64_buf));
        assert_eq!(i64_col.as_i64(0), None);
        assert_eq!(i64_col.as_i64(1), Some(-9));

        let f64_ty = DataType::from_name("Nullable(Float64)").unwrap();
        let mut f64_buf = ColumnBuffer::new(&f64_ty);
        f64_buf.push(Value::Null).unwrap();
        f64_buf.push(Value::Float64(1.5)).unwrap();
        let f64_col = Column::new(Arc::new(f64_buf));
        assert_eq!(f64_col.as_f64(0), None);
        assert_eq!(f64_col.as_f64(1), Some(1.5));
    }

    #[test]
    fn string_reader_handles_nullable_dictionary_fixed_string_and_non_string() {
        for (ty_name, non_null, expected) in [
            ("Nullable(String)", Value::string("hi"), b"hi".as_slice()),
            (
                "LowCardinality(Nullable(String))",
                Value::string("hi"),
                b"hi".as_slice(),
            ),
            (
                "Nullable(FixedString(4))",
                Value::String(b"hi\0\0".as_slice().into()),
                b"hi\0\0".as_slice(),
            ),
            (
                "LowCardinality(Nullable(FixedString(4)))",
                Value::String(b"hi\0\0".as_slice().into()),
                b"hi\0\0".as_slice(),
            ),
        ] {
            let ty = DataType::from_name(ty_name).unwrap();
            let mut buf = ColumnBuffer::new(&ty);
            buf.push(Value::Null).unwrap();
            buf.push(non_null).unwrap();
            let col = Column::new(Arc::new(buf));
            assert_eq!(col.as_bytes(0), None, "as_bytes NULL for {ty_name}");
            assert_eq!(
                col.as_bytes(1),
                Some(expected),
                "as_bytes non-NULL for {ty_name}"
            );

            let read = col.string_reader();
            assert_eq!(read(0), None, "string_reader NULL for {ty_name}");
            assert_eq!(
                read(1),
                Some(expected),
                "string_reader non-NULL for {ty_name}"
            );
        }

        // Non-string columns must return None from string_reader.
        let mut int_buf = ColumnBuffer::new(&DataType::Int64);
        int_buf.push(Value::Int64(123)).unwrap();
        let int_col = Column::new(Arc::new(int_buf));
        let int_read = int_col.string_reader();
        assert_eq!(int_read(0), None);

        // Constant NULL string must also return None.
        let null_const = Column::constant(
            DataType::from_name("Nullable(String)").unwrap(),
            Value::Null,
            2,
        );
        let null_read = null_const.string_reader();
        assert_eq!(null_read(0), None);
    }
}
