/*!
 * Streaming Excel Open XML (`.xlsx`) worksheet decoder and bounded schema inference.
 *
 * Uses `calamine`'s streaming [`calamine::XlsxCellReader`] so large workbooks are read row by row
 * without materializing the complete worksheet grid in memory.
 */

use std::collections::VecDeque;
use std::io::BufReader;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::thread::JoinHandle;

use calamine::{DataRef, Reader, SheetVisible, Xlsx};
use coordinator_memory::{MemoryTracker, Reservation, row_bytes};
use coordinator_types::{
    CastMode, Caster, DataType, Error, ErrorCode, Result, Row, Value, read_text,
};

use crate::input::{InputColumn, InputConfig, InputSchema};
use crate::options::FormatOptions;
use crate::source::ReadSeek;

/** Maximum column count permitted by the OOXML worksheet specification (`A`..`XFD`). */
const MAX_XLSX_COLUMNS: usize = 16_384;

/** One bounded inclusive 0-based worksheet cell rectangle (`A1:D10`). */
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CellRange {
    pub start_row: u32,
    pub start_col: u32,
    pub end_row: u32,
    pub end_col: u32,
}

impl CellRange {
    /**
     * Parse an A1-style cell range such as `"A1:D100"` or a single cell `"B2"`.
     *
     * # Errors
     *
     * * `INVALID_ARGUMENT` - `spec` is not a valid A1 cell or `start:end` range, or `start > end`.
     *
     * # Examples
     *
     * ```
     * use coordinator_fileformat::xlsx::CellRange;
     *
     * let r = CellRange::parse_a1("B2:D10").unwrap();
     * assert_eq!((r.start_row, r.start_col, r.end_row, r.end_col), (1, 1, 9, 3));
     * ```
     */
    pub fn parse_a1(spec: &str) -> Result<Self> {
        let trimmed = spec.trim();
        let (start_str, end_str) = match trimmed.split_once(':') {
            Some((left, right)) => (left.trim(), right.trim()),
            None => (trimmed, trimmed),
        };
        let (start_row, start_col) = parse_a1_cell(start_str)?;
        let (end_row, end_col) = parse_a1_cell(end_str)?;
        if start_row > end_row || start_col > end_col {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!("Invalid xlsx_range '{spec}': start cell must precede end cell"),
            ));
        }
        let range_width = u64::from(end_col - start_col) + 1;
        if range_width > MAX_XLSX_COLUMNS as u64 {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "Invalid xlsx_range '{spec}': column span {range_width} exceeds maximum {MAX_XLSX_COLUMNS}"
                ),
            ));
        }
        Ok(Self {
            start_row,
            start_col,
            end_row,
            end_col,
        })
    }

    fn contains(&self, row: u32, col: u32) -> bool {
        row >= self.start_row && row <= self.end_row && col >= self.start_col && col <= self.end_col
    }
}

fn parse_a1_cell(cell: &str) -> Result<(u32, u32)> {
    let bytes = cell.as_bytes();
    let mut index = 0;
    let mut col: u32 = 0;
    while index < bytes.len() && bytes[index].is_ascii_alphabetic() {
        let digit = (bytes[index].to_ascii_uppercase() - b'A') as u32 + 1;
        col = col
            .checked_mul(26)
            .and_then(|v| v.checked_add(digit))
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::InvalidArgument,
                    format!("Invalid xlsx_range cell '{cell}'"),
                )
            })?;
        index += 1;
    }
    if col == 0 || index == bytes.len() {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("Invalid xlsx_range cell '{cell}'"),
        ));
    }
    let row: u32 = cell[index..].parse().map_err(|_| {
        Error::new(
            ErrorCode::InvalidArgument,
            format!("Invalid xlsx_range cell '{cell}'"),
        )
    })?;
    if row == 0 {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("Invalid xlsx_range cell '{cell}': row numbers start at 1"),
        ));
    }
    Ok((row - 1, col - 1))
}

fn open_workbook(reader: Box<dyn ReadSeek>) -> Result<Xlsx<BufReader<Box<dyn ReadSeek>>>> {
    Xlsx::new(BufReader::new(reader)).map_err(|error| {
        Error::new(
            ErrorCode::FormatError,
            format!("Cannot open XLSX workbook: {error}"),
        )
    })
}

fn resolve_sheet_name(workbook: &Xlsx<BufReader<Box<dyn ReadSeek>>>, spec: &str) -> Result<String> {
    let sheets = workbook.sheets_metadata();
    if sheets.is_empty() {
        return Err(Error::new(
            ErrorCode::CannotExtractTableStructure,
            "XLSX workbook contains no worksheets",
        ));
    }
    let spec = spec.trim();
    if spec.is_empty() {
        if let Some(sheet) = sheets
            .iter()
            .find(|sheet| sheet.visible == SheetVisible::Visible)
        {
            return Ok(sheet.name.clone());
        }
        return Ok(sheets[0].name.clone());
    }
    if let Some(sheet) = sheets.iter().find(|sheet| sheet.name == spec) {
        return Ok(sheet.name.clone());
    }
    if let Ok(one_based) = spec.parse::<usize>()
        && one_based >= 1
        && one_based <= sheets.len()
    {
        return Ok(sheets[one_based - 1].name.clone());
    }
    Err(Error::new(
        ErrorCode::InvalidArgument,
        format!("XLSX worksheet '{spec}' not found"),
    ))
}

#[derive(Clone, Debug)]
enum OwnedCell {
    Empty,
    Int(i64),
    Float(f64),
    Bool(bool),
    String(String),
    Date(i64),
    DateTimeMs(i64),
    DateTimeIso(String),
}

impl OwnedCell {
    fn from_ref(cell: &DataRef<'_>) -> Self {
        match cell {
            DataRef::Empty => Self::Empty,
            DataRef::Int(v) => Self::Int(*v),
            DataRef::Float(v) => Self::Float(*v),
            DataRef::Bool(v) => Self::Bool(*v),
            DataRef::String(s) => Self::String(s.clone()),
            DataRef::SharedString(s) => Self::String((*s).to_owned()),
            DataRef::DateTime(dt) => {
                if let Some(naive) = dt.as_datetime() {
                    let secs = naive.and_utc().timestamp();
                    let millis = naive.and_utc().timestamp_subsec_millis() as i64;
                    let total_ms = secs.saturating_mul(1000).saturating_add(millis);
                    if secs.rem_euclid(86_400) == 0 && millis == 0 {
                        Self::Date(secs.div_euclid(86_400))
                    } else {
                        Self::DateTimeMs(total_ms)
                    }
                } else {
                    Self::Float(dt.as_f64())
                }
            }
            DataRef::DateTimeIso(s) => Self::DateTimeIso(s.clone()),
            DataRef::DurationIso(s) => Self::String(s.clone()),
            DataRef::Error(e) => Self::String(e.to_string()),
        }
    }

    fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    fn as_header_text(&self) -> String {
        match self {
            Self::Empty => String::new(),
            Self::Int(v) => v.to_string(),
            Self::Float(v) => v.to_string(),
            Self::Bool(v) => v.to_string(),
            Self::String(s) | Self::DateTimeIso(s) => s.trim().to_owned(),
            Self::Date(days) => {
                let mut buf = Vec::new();
                coordinator_types::write_text(
                    &DataType::Date32,
                    &Value::Int64(*days),
                    coordinator_types::TextStyle::Plain,
                    &mut buf,
                );
                String::from_utf8_lossy(&buf).into_owned()
            }
            Self::DateTimeMs(ms) => {
                let mut buf = Vec::new();
                coordinator_types::write_text(
                    &DataType::DateTime64(3, None),
                    &Value::Int64(*ms),
                    coordinator_types::TextStyle::Plain,
                    &mut buf,
                );
                String::from_utf8_lossy(&buf).into_owned()
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InferredKind {
    Unknown,
    Bool,
    Int64,
    Float64,
    Date32,
    DateTime64,
    String,
}

impl InferredKind {
    fn merge(self, other: Self) -> Self {
        if self == Self::Unknown {
            return other;
        }
        if other == Self::Unknown || self == other {
            return self;
        }
        match (self, other) {
            (Self::Int64, Self::Float64) | (Self::Float64, Self::Int64) => Self::Float64,
            (Self::Date32, Self::DateTime64) | (Self::DateTime64, Self::Date32) => Self::DateTime64,
            _ => Self::String,
        }
    }

    fn from_cell(cell: &OwnedCell) -> Self {
        match cell {
            OwnedCell::Empty => Self::Unknown,
            OwnedCell::Bool(_) => Self::Bool,
            OwnedCell::Int(_) => Self::Int64,
            OwnedCell::Float(v) => {
                // `i64::MIN as f64` is exact (-2^63), whereas `i64::MAX as f64` rounds up to
                // +2^63, which does not fit in `i64`; use strict `<` for the upper bound.
                if v.is_finite()
                    && v.fract() == 0.0
                    && *v >= i64::MIN as f64
                    && *v < i64::MAX as f64
                {
                    Self::Int64
                } else {
                    Self::Float64
                }
            }
            OwnedCell::Date(_) => Self::Date32,
            OwnedCell::DateTimeMs(_) => Self::DateTime64,
            OwnedCell::DateTimeIso(s) => {
                if coordinator_types::time::parse_date32(s.as_bytes()).is_ok()
                    && !s.contains('T')
                    && !s.contains(' ')
                {
                    Self::Date32
                } else if coordinator_types::time::parse_date_time64(
                    s.as_bytes(),
                    3,
                    &coordinator_types::time::TimeZone::utc(),
                )
                .is_ok()
                {
                    Self::DateTime64
                } else {
                    Self::String
                }
            }
            OwnedCell::String(_) => Self::String,
        }
    }

    fn to_data_type(self) -> DataType {
        let base = match self {
            Self::Unknown | Self::String => DataType::String,
            Self::Bool => DataType::Bool,
            Self::Int64 => DataType::Int64,
            Self::Float64 => DataType::Float64,
            Self::Date32 => DataType::Date32,
            Self::DateTime64 => DataType::DateTime64(3, None),
        };
        base.make_nullable()
    }
}

/**
 * Infer a table schema from an XLSX workbook using streaming cell iteration bounded by
 * `config.preview_rows`.
 *
 * # Errors
 *
 * * `FORMAT_ERROR` - invalid ZIP/XML workbook or worksheet structure.
 * * `INVALID_ARGUMENT` - invalid `xlsx_sheet` or `xlsx_range`.
 * * `CANNOT_EXTRACT_TABLE_STRUCTURE` - worksheet or selected range contains no columns/rows.
 */
pub fn infer_schema(
    reader: Box<dyn ReadSeek>,
    config: InputConfig,
    options: &FormatOptions,
    memory: &MemoryTracker,
) -> Result<InputSchema> {
    let range = if options.xlsx_range.trim().is_empty() {
        None
    } else {
        Some(CellRange::parse_a1(&options.xlsx_range)?)
    };
    let mut workbook = open_workbook(reader)?;
    let sheet_name = resolve_sheet_name(&workbook, &options.xlsx_sheet)?;
    let mut cells = workbook
        .worksheet_cells_reader(&sheet_name)
        .map_err(|error| {
            Error::new(
                ErrorCode::FormatError,
                format!("Cannot read XLSX worksheet '{sheet_name}': {error}"),
            )
        })?;

    let mut held = Reservation::new(memory);
    let mut col_origin: Option<u32> = range.map(|r| r.start_col);
    let mut header_names: Option<Vec<String>> = None;
    let mut kinds: Vec<InferredKind> = Vec::new();
    let mut sampled_rows: usize = 0;
    let preview_limit = config.preview_rows.max(1);

    let mut current_row_idx: Option<u32> = None;
    let mut current_row_cells: Vec<(u32, OwnedCell)> = Vec::new();

    let flush_row = |row_cells: &mut Vec<(u32, OwnedCell)>,
                     col_origin: &mut Option<u32>,
                     header_names: &mut Option<Vec<String>>,
                     kinds: &mut Vec<InferredKind>,
                     sampled_rows: &mut usize,
                     held: &mut Reservation|
     -> Result<bool> {
        let has_value = row_cells.iter().any(|(_, cell)| !cell.is_empty());
        if !has_value {
            row_cells.clear();
            return Ok(false);
        }
        let min_col = row_cells.iter().map(|(c, _)| *c).min().unwrap_or(0);
        let origin = *col_origin.get_or_insert(min_col);
        let max_col = row_cells.iter().map(|(c, _)| *c).max().unwrap_or(origin);
        let width_u64 = u64::from(max_col.saturating_sub(origin)) + 1;
        if width_u64 > MAX_XLSX_COLUMNS as u64 {
            return Err(Error::new(
                ErrorCode::FormatError,
                format!(
                    "XLSX worksheet '{sheet_name}' column span {width_u64} exceeds maximum {MAX_XLSX_COLUMNS}"
                ),
            ));
        }
        let width = width_u64 as usize;
        if let Some(r) = range {
            let range_width = (u64::from(r.end_col - r.start_col) + 1) as usize;
            if kinds.len() < range_width {
                let extra = (range_width - kinds.len()) * std::mem::size_of::<InferredKind>();
                held.grow(extra as u64)?;
                kinds.resize(range_width, InferredKind::Unknown);
            }
        }
        if options.xlsx_header && header_names.is_none() {
            let target_len = width.max(kinds.len());
            let base_bytes =
                (target_len as u64).saturating_mul(std::mem::size_of::<String>() as u64);
            held.grow(base_bytes)?;
            let mut names = vec![String::new(); target_len];
            let mut text_bytes = 0u64;
            for (col, cell) in row_cells.drain(..) {
                if col >= origin {
                    let idx = (col - origin) as usize;
                    let text = cell.as_header_text();
                    text_bytes = text_bytes.saturating_add(text.capacity() as u64);
                    names[idx] = text;
                }
            }
            held.grow(text_bytes)?;
            if kinds.len() < names.len() {
                let extra = (names.len() - kinds.len()) * std::mem::size_of::<InferredKind>();
                held.grow(extra as u64)?;
                kinds.resize(names.len(), InferredKind::Unknown);
            }
            *header_names = Some(names);
            return Ok(false);
        }

        if kinds.len() < width {
            let extra = (width - kinds.len()) * std::mem::size_of::<InferredKind>();
            held.grow(extra as u64)?;
            kinds.resize(width, InferredKind::Unknown);
        }
        for (col, cell) in row_cells.drain(..) {
            if col >= origin {
                let idx = (col - origin) as usize;
                let cell_kind = InferredKind::from_cell(&cell);
                kinds[idx] = kinds[idx].merge(cell_kind);
            }
        }
        *sampled_rows += 1;
        Ok(*sampled_rows >= preview_limit)
    };

    while let Some(cell) = cells.next_cell().map_err(|error| {
        Error::new(
            ErrorCode::FormatError,
            format!("Cannot parse XLSX worksheet '{sheet_name}': {error}"),
        )
    })? {
        let (r, c) = cell.get_position();
        if let Some(bounds) = range {
            if r > bounds.end_row {
                break;
            }
            if !bounds.contains(r, c) {
                continue;
            }
        }
        if let Some(prev_r) = current_row_idx
            && r != prev_r
            && flush_row(
                &mut current_row_cells,
                &mut col_origin,
                &mut header_names,
                &mut kinds,
                &mut sampled_rows,
                &mut held,
            )?
        {
            break;
        }
        current_row_idx = Some(r);
        if current_row_cells.len() >= MAX_XLSX_COLUMNS {
            return Err(Error::new(
                ErrorCode::FormatError,
                format!(
                    "XLSX worksheet '{sheet_name}' row exceeds maximum {MAX_XLSX_COLUMNS} columns"
                ),
            ));
        }
        current_row_cells.push((c, OwnedCell::from_ref(cell.get_value())));
    }
    if !current_row_cells.is_empty() && sampled_rows < preview_limit {
        let _ = flush_row(
            &mut current_row_cells,
            &mut col_origin,
            &mut header_names,
            &mut kinds,
            &mut sampled_rows,
            &mut held,
        )?;
    }

    let col_count = header_names
        .as_ref()
        .map_or(kinds.len(), |names| names.len().max(kinds.len()));
    if col_count == 0 {
        return Err(Error::new(
            ErrorCode::CannotExtractTableStructure,
            format!("Cannot extract table structure from empty XLSX worksheet '{sheet_name}'"),
        ));
    }

    let mut columns = Vec::with_capacity(col_count);
    for idx in 0..col_count {
        let raw_name = header_names
            .as_ref()
            .and_then(|names| names.get(idx))
            .map(String::as_str)
            .unwrap_or("");
        let name = if raw_name.is_empty() {
            format!("c{}", idx + 1)
        } else {
            raw_name.to_owned()
        };
        let kind = kinds.get(idx).copied().unwrap_or(InferredKind::Unknown);
        columns.push(InputColumn::new(name, kind.to_data_type()));
    }
    Ok(columns)
}

/**
 * Streaming row reader over one XLSX worksheet.
 *
 * Uses a bounded background producer channel (`sync_channel(2)`) around `calamine`'s
 * borrow-scoped `XlsxCellReader` so memory stays O(batch_size) and dropping the reader
 * immediately stops reading the workbook (e.g., on `LIMIT` or cancellation).
 */
pub struct XlsxReader {
    rx: Receiver<Result<(Vec<Row>, u64)>>,
    cancel: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
    pending: VecDeque<Row>,
    held: Reservation,
    held_bytes: u64,
    done: bool,
}

impl XlsxReader {
    /**
     * Open a streaming XLSX reader targeting `schema` (optionally restricted to `projection`
     * column indices).
     *
     * # Errors
     *
     * * `INVALID_ARGUMENT` - invalid `xlsx_range` setting.
     */
    pub fn new(
        reader: Box<dyn ReadSeek>,
        schema: InputSchema,
        projection: Option<Vec<usize>>,
        batch_size: usize,
        options: FormatOptions,
        memory: MemoryTracker,
    ) -> Result<Self> {
        let range = if options.xlsx_range.trim().is_empty() {
            None
        } else {
            Some(CellRange::parse_a1(&options.xlsx_range)?)
        };
        let batch_size = batch_size.clamp(1, 8192);
        let cancel = Arc::new(AtomicBool::new(false));
        let cancel_worker = Arc::clone(&cancel);
        let (tx, rx) = mpsc::sync_channel::<Result<(Vec<Row>, u64)>>(2);
        let handle = std::thread::Builder::new()
            .name("xlsx-reader".to_owned())
            .spawn(move || {
                let result = produce_xlsx_batches(
                    reader,
                    &schema,
                    projection.as_deref(),
                    batch_size,
                    range,
                    &options,
                    &cancel_worker,
                    &tx,
                );
                if let Err(error) = result {
                    let _ = tx.send(Err(error));
                }
            })
            .map_err(|error| {
                Error::new(
                    ErrorCode::IoError,
                    format!("Cannot start XLSX reader thread: {error}"),
                )
            })?;
        Ok(Self {
            rx,
            cancel,
            handle: Some(handle),
            pending: VecDeque::new(),
            held: Reservation::new(&memory),
            held_bytes: 0,
            done: false,
        })
    }

    /** Pull the next decoded row from the worksheet, or `None` at EOF. */
    pub fn next_row(&mut self) -> Result<Option<Row>> {
        loop {
            if let Some(row) = self.pending.pop_front() {
                let release = if self.pending.is_empty() {
                    self.held_bytes
                } else {
                    row_bytes(&row).min(self.held_bytes)
                };
                self.held.shrink(release);
                self.held_bytes -= release;
                return Ok(Some(row));
            }
            if self.done {
                return Ok(None);
            }
            match self.rx.recv() {
                Ok(Ok((rows, bytes))) => {
                    self.held.grow(bytes)?;
                    self.held_bytes += bytes;
                    self.pending.extend(rows);
                }
                Ok(Err(error)) => {
                    self.done = true;
                    return Err(error);
                }
                Err(_) => {
                    self.done = true;
                    return Ok(None);
                }
            }
        }
    }
}

impl Drop for XlsxReader {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::Relaxed);
        // Drop receiver first so any blocked `tx.send(...)` wakes up immediately.
        let (_, dummy) = mpsc::sync_channel(0);
        let _ = std::mem::replace(&mut self.rx, dummy);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn produce_xlsx_batches(
    reader: Box<dyn ReadSeek>,
    schema: &InputSchema,
    projection: Option<&[usize]>,
    batch_size: usize,
    range: Option<CellRange>,
    options: &FormatOptions,
    cancel: &AtomicBool,
    tx: &mpsc::SyncSender<Result<(Vec<Row>, u64)>>,
) -> Result<()> {
    let mut workbook = open_workbook(reader)?;
    let sheet_name = resolve_sheet_name(&workbook, &options.xlsx_sheet)?;
    let mut cells = workbook
        .worksheet_cells_reader(&sheet_name)
        .map_err(|error| {
            Error::new(
                ErrorCode::FormatError,
                format!("Cannot read XLSX worksheet '{sheet_name}': {error}"),
            )
        })?;

    let mut included = vec![true; schema.len()];
    if let Some(indices) = projection {
        included.fill(false);
        for &idx in indices {
            if idx < included.len() {
                included[idx] = true;
            }
        }
    }
    let default_values: Vec<Value> = schema
        .iter()
        .map(|col| {
            if col.data_type.holds_null() {
                Value::Null
            } else {
                col.data_type.default_value()
            }
        })
        .collect();

    let mut col_origin: Option<u32> = range.map(|r| r.start_col);
    let mut header_consumed = !options.xlsx_header;
    let mut last_emitted_row: Option<u32> = None;

    let mut current_row_idx: Option<u32> = None;
    let mut current_row_cells: Vec<(u32, OwnedCell)> = Vec::new();
    let mut batch: Vec<Row> = Vec::with_capacity(batch_size.min(1024));
    let mut batch_bytes: u64 = 0;

    let mut emit_row = |row_idx: u32,
                        row_cells: &mut Vec<(u32, OwnedCell)>,
                        batch: &mut Vec<Row>,
                        batch_bytes: &mut u64|
     -> Result<bool> {
        let has_value = row_cells.iter().any(|(_, cell)| !cell.is_empty());
        if !has_value && options.xlsx_skip_empty_rows {
            row_cells.clear();
            return Ok(true);
        }
        let min_col = row_cells.iter().map(|(c, _)| *c).min().unwrap_or(0);
        let origin = *col_origin.get_or_insert(min_col);

        if !header_consumed {
            if !has_value {
                row_cells.clear();
                return Ok(true);
            }
            header_consumed = true;
            last_emitted_row = Some(row_idx);
            row_cells.clear();
            return Ok(true);
        }

        // Fill gap rows if `xlsx_skip_empty_rows` is false.
        if !options.xlsx_skip_empty_rows
            && let Some(prev) = last_emitted_row
            && let Some(gap_start) = prev.checked_add(1)
            && row_idx > gap_start
        {
            for _ in gap_start..row_idx {
                if cancel.load(Ordering::Relaxed) {
                    return Ok(false);
                }
                let empty_row: Row = default_values.clone();
                *batch_bytes += row_bytes(&empty_row);
                batch.push(empty_row);
                if batch.len() >= batch_size {
                    let out = std::mem::take(batch);
                    let bytes = std::mem::take(batch_bytes);
                    if tx.send(Ok((out, bytes))).is_err() {
                        return Ok(false);
                    }
                }
            }
        }
        last_emitted_row = Some(row_idx);

        if !row_cells.is_sorted_by_key(|(c, _)| *c) {
            row_cells.sort_by_key(|(c, _)| *c);
        }
        // Emit full schema width; unprojected columns receive cheap defaults without cell parsing.
        let mut row: Row = Vec::with_capacity(schema.len());
        let mut cell_pos = 0usize;
        for (col_idx, column) in schema.iter().enumerate() {
            if !included[col_idx] {
                row.push(default_values[col_idx].clone());
                continue;
            }
            let cell = match u32::try_from(col_idx)
                .ok()
                .and_then(|offset| origin.checked_add(offset))
            {
                Some(target_col) => {
                    while cell_pos < row_cells.len() && row_cells[cell_pos].0 < target_col {
                        cell_pos += 1;
                    }
                    if cell_pos < row_cells.len() && row_cells[cell_pos].0 == target_col {
                        let found = &row_cells[cell_pos].1;
                        cell_pos += 1;
                        found
                    } else {
                        &OwnedCell::Empty
                    }
                }
                None => &OwnedCell::Empty,
            };
            row.push(convert_cell(cell, &column.data_type)?);
        }
        row_cells.clear();
        *batch_bytes += row_bytes(&row);
        batch.push(row);
        if batch.len() >= batch_size {
            let out = std::mem::take(batch);
            let bytes = std::mem::take(batch_bytes);
            if tx.send(Ok((out, bytes))).is_err() {
                return Ok(false);
            }
        }
        Ok(true)
    };

    while let Some(cell) = cells.next_cell().map_err(|error| {
        Error::new(
            ErrorCode::FormatError,
            format!("Cannot parse XLSX worksheet '{sheet_name}': {error}"),
        )
    })? {
        if cancel.load(Ordering::Relaxed) {
            return Ok(());
        }
        let (r, c) = cell.get_position();
        if let Some(bounds) = range {
            if r > bounds.end_row {
                break;
            }
            if !bounds.contains(r, c) {
                continue;
            }
        }
        if let Some(prev_r) = current_row_idx
            && r != prev_r
            && !emit_row(prev_r, &mut current_row_cells, &mut batch, &mut batch_bytes)?
        {
            return Ok(());
        }
        current_row_idx = Some(r);
        if current_row_cells.len() >= MAX_XLSX_COLUMNS {
            return Err(Error::new(
                ErrorCode::FormatError,
                format!(
                    "XLSX worksheet '{sheet_name}' row exceeds maximum {MAX_XLSX_COLUMNS} columns"
                ),
            ));
        }
        current_row_cells.push((c, OwnedCell::from_ref(cell.get_value())));
    }

    if let Some(last_r) = current_row_idx
        && !current_row_cells.is_empty()
        && !emit_row(last_r, &mut current_row_cells, &mut batch, &mut batch_bytes)?
    {
        return Ok(());
    }
    if !batch.is_empty() {
        let _ = tx.send(Ok((batch, batch_bytes)));
    }
    Ok(())
}

fn convert_cell(cell: &OwnedCell, target: &DataType) -> Result<Value> {
    if cell.is_empty() {
        return Ok(if target.holds_null() {
            Value::Null
        } else {
            target.default_value()
        });
    }
    let inner = target.remove_low_cardinality().remove_nullable();
    let value = match (cell, inner) {
        (OwnedCell::String(s), DataType::String) => Value::string(s),
        (OwnedCell::DateTimeIso(s), DataType::String) => Value::string(s),
        (OwnedCell::Int(v), DataType::Int64) => Value::Int64(*v),
        (OwnedCell::Int(v), DataType::Float64) => Value::Float64(*v as f64),
        (OwnedCell::Float(v), DataType::Float64) => Value::Float64(*v),
        (OwnedCell::Float(v), DataType::Float32) => Value::Float64((*v as f32) as f64),
        (OwnedCell::Bool(b), DataType::Bool) => Value::UInt64(u64::from(*b)),
        (OwnedCell::Int(v), _) => {
            let caster = Caster::new(&DataType::Int64, inner, CastMode::Cast)?;
            caster.cast(Value::Int64(*v))?
        }
        (OwnedCell::Float(v), _) => {
            if matches!(
                inner,
                DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
            ) && v.is_finite()
                && v.fract() == 0.0
                && *v >= i64::MIN as f64
                && *v < i64::MAX as f64
            {
                let caster = Caster::new(&DataType::Int64, inner, CastMode::Cast)?;
                caster.cast(Value::Int64(*v as i64))?
            } else {
                let caster = Caster::new(&DataType::Float64, inner, CastMode::Cast)?;
                caster.cast(Value::Float64(*v))?
            }
        }
        (OwnedCell::Bool(b), _) => {
            let caster = Caster::new(&DataType::Bool, inner, CastMode::Cast)?;
            caster.cast(Value::UInt64(u64::from(*b)))?
        }
        (OwnedCell::Date(days), DataType::Date32) => Value::Int64(*days),
        (OwnedCell::Date(days), _) => {
            let mut text = Vec::new();
            coordinator_types::write_text(
                &DataType::Date32,
                &Value::Int64(*days),
                coordinator_types::TextStyle::Plain,
                &mut text,
            );
            read_text(inner, &text).map_err(|error| {
                Error::new(
                    ErrorCode::FormatError,
                    format!(
                        "Cannot convert XLSX date cell to {target}: {}",
                        error.message()
                    ),
                )
            })?
        }
        (OwnedCell::DateTimeMs(ms), DataType::DateTime64(3, None)) => Value::Int64(*ms),
        (OwnedCell::DateTimeMs(ms), _) => {
            let mut text = Vec::new();
            coordinator_types::write_text(
                &DataType::DateTime64(3, None),
                &Value::Int64(*ms),
                coordinator_types::TextStyle::Plain,
                &mut text,
            );
            read_text(inner, &text).map_err(|error| {
                Error::new(
                    ErrorCode::FormatError,
                    format!(
                        "Cannot convert XLSX datetime cell to {target}: {}",
                        error.message()
                    ),
                )
            })?
        }
        (OwnedCell::String(s) | OwnedCell::DateTimeIso(s), _) => read_text(inner, s.as_bytes())
            .map_err(|error| {
                Error::new(
                    ErrorCode::FormatError,
                    format!(
                        "Cannot parse XLSX cell '{s}' as {target}: {}",
                        error.message()
                    ),
                )
            })?,
        (OwnedCell::Empty, _) => unreachable!("handled above"),
    };
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a1_ranges_and_rejects_invalid_specs() {
        let range = CellRange::parse_a1("A1:Z100").unwrap();
        assert_eq!(
            (
                range.start_row,
                range.start_col,
                range.end_row,
                range.end_col
            ),
            (0, 0, 99, 25)
        );
        let single = CellRange::parse_a1("AA2").unwrap();
        assert_eq!(
            (
                single.start_row,
                single.start_col,
                single.end_row,
                single.end_col
            ),
            (1, 26, 1, 26)
        );
        assert_eq!(
            CellRange::parse_a1("B5:A1").unwrap_err().error_code(),
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            CellRange::parse_a1("A0:B2").unwrap_err().error_code(),
            ErrorCode::InvalidArgument
        );
        assert_eq!(
            CellRange::parse_a1("123").unwrap_err().error_code(),
            ErrorCode::InvalidArgument
        );
    }

    #[test]
    fn float_two_pow_63_is_not_truncated_as_i64() {
        let two_pow_63 = (1u64 << 63) as f64;
        assert_eq!(
            InferredKind::from_cell(&OwnedCell::Float(two_pow_63)),
            InferredKind::Float64
        );
        assert_eq!(
            convert_cell(&OwnedCell::Float(two_pow_63), &DataType::UInt64).unwrap(),
            Value::UInt64(1u64 << 63)
        );
    }

    #[test]
    fn low_cardinality_nullable_preserves_empty_cells_as_null_and_converts_values() {
        let lc_nullable_str = DataType::from_name("LowCardinality(Nullable(String))").unwrap();
        assert_eq!(
            convert_cell(&OwnedCell::Empty, &lc_nullable_str).unwrap(),
            Value::Null
        );
        assert_eq!(
            convert_cell(&OwnedCell::String("hello".into()), &lc_nullable_str).unwrap(),
            Value::string("hello")
        );

        let lc_nullable_i64 = DataType::from_name("LowCardinality(Nullable(Int64))").unwrap();
        assert_eq!(
            convert_cell(&OwnedCell::Empty, &lc_nullable_i64).unwrap(),
            Value::Null
        );
        assert_eq!(
            convert_cell(&OwnedCell::Float(42.0), &lc_nullable_i64).unwrap(),
            Value::Int64(42)
        );
    }
}
