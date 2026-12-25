/*! Excel Open XML (`.xlsx`) output writer backed by `rust_xlsxwriter`. */

use std::io::Write;

use coordinator_fileformat::options::FormatOptions;
use coordinator_fileformat::output::{OutputBatch, OutputState, OutputWriter};
use coordinator_types::{DataType, Error, ErrorCode, Result, TextStyle, Value, write_text};
use rust_xlsxwriter::{Workbook, Worksheet};

const MAX_XLSX_ROWS: usize = 1_048_576;
const MAX_XLSX_COLS: usize = 16_384;
const MAX_EXACT_F64_INT: i64 = 1_i64 << 53;

/** Incremental `.xlsx` workbook output writer. */
pub struct XlsxWriter<'a> {
    out: &'a mut dyn Write,
    workbook: Workbook,
    sheet_name: String,
    write_header: bool,
    header_written: bool,
    next_row: u32,
    state: OutputState,
}

impl<'a> XlsxWriter<'a> {
    /**
     * Create a new `.xlsx` output writer targeting `out`.
     *
     * # Errors
     *
     * * `INVALID_ARGUMENT` - `options.xlsx_sheet` is not a valid worksheet name.
     */
    pub fn new(out: &'a mut dyn Write, options: &FormatOptions) -> Result<Self> {
        let mut workbook = Workbook::new();
        let sheet_name = if options.xlsx_sheet.trim().is_empty() {
            "Sheet1".to_owned()
        } else {
            options.xlsx_sheet.trim().to_owned()
        };
        let sheet = workbook.add_worksheet();
        sheet.set_name(&sheet_name).map_err(|error| {
            Error::new(
                ErrorCode::InvalidArgument,
                format!("Invalid XLSX sheet name '{sheet_name}': {error}"),
            )
        })?;
        Ok(Self {
            out,
            workbook,
            sheet_name,
            write_header: options.xlsx_header,
            header_written: false,
            next_row: 0,
            state: OutputState::default(),
        })
    }

    fn worksheet(&mut self) -> Result<&mut Worksheet> {
        self.workbook.worksheet_from_index(0).map_err(|error| {
            Error::internal(format!(
                "missing XLSX worksheet '{}': {error}",
                self.sheet_name
            ))
        })
    }
}

impl OutputWriter for XlsxWriter<'_> {
    fn write_batch(&mut self, batch: OutputBatch<'_>) -> Result<()> {
        self.state.check_open()?;
        if batch.columns.len() > MAX_XLSX_COLS {
            return Err(Error::new(
                ErrorCode::SqlLimitExceeded,
                format!(
                    "XLSX output supports at most {MAX_XLSX_COLS} columns, got {}",
                    batch.columns.len()
                ),
            ));
        }

        let write_header = self.write_header && !self.header_written;
        if write_header {
            self.header_written = true;
            let row_idx = self.next_row;
            self.next_row = self.next_row.saturating_add(1);
            let sheet = self.worksheet()?;
            for (col_idx, column) in batch.columns.iter().enumerate() {
                sheet
                    .write_string(row_idx, col_idx as u16, &column.name)
                    .map_err(xlsx_write_error)?;
            }
        }

        let total_rows = self.next_row as usize + batch.rows.len();
        if total_rows > MAX_XLSX_ROWS {
            return Err(Error::new(
                ErrorCode::SqlLimitExceeded,
                format!("XLSX output exceeds the worksheet limit of {MAX_XLSX_ROWS} rows"),
            ));
        }

        let mut text_buf = Vec::new();
        for row in batch.rows {
            let row_idx = self.next_row;
            self.next_row = self.next_row.saturating_add(1);
            let sheet = self.worksheet()?;
            for (col_idx, (column, value)) in batch.columns.iter().zip(row).enumerate() {
                write_cell(
                    sheet,
                    row_idx,
                    col_idx as u16,
                    &column.data_type,
                    value,
                    &mut text_buf,
                )?;
            }
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        self.state.finish_once(|| {
            let bytes = self.workbook.save_to_buffer().map_err(xlsx_write_error)?;
            self.out.write_all(&bytes)?;
            self.out.flush()?;
            Ok(())
        })
    }
}

fn write_cell(
    sheet: &mut Worksheet,
    row: u32,
    col: u16,
    data_type: &DataType,
    value: &Value,
    text_buf: &mut Vec<u8>,
) -> Result<()> {
    if matches!(value, Value::Null) {
        return Ok(());
    }
    let mut inner = data_type;
    loop {
        match inner {
            DataType::Nullable(next) | DataType::LowCardinality(next) => inner = next.as_ref(),
            DataType::SimpleAggregateFunction(signature) => inner = &signature.args[0],
            _ => break,
        }
    }
    match (inner, value) {
        (DataType::Bool, Value::UInt64(v)) => {
            sheet
                .write_boolean(row, col, *v != 0)
                .map_err(xlsx_write_error)?;
        }
        (DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64, Value::Int64(v))
            if (-MAX_EXACT_F64_INT..=MAX_EXACT_F64_INT).contains(v) =>
        {
            sheet
                .write_number(row, col, *v as f64)
                .map_err(xlsx_write_error)?;
        }
        (
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64,
            Value::UInt64(v),
        ) if *v <= MAX_EXACT_F64_INT as u64 => {
            sheet
                .write_number(row, col, *v as f64)
                .map_err(xlsx_write_error)?;
        }
        (
            DataType::Float16 | DataType::BFloat16 | DataType::Float32 | DataType::Float64,
            Value::Float64(v),
        ) if v.is_finite() => {
            sheet.write_number(row, col, *v).map_err(xlsx_write_error)?;
        }
        (DataType::String, Value::String(bytes)) => {
            let text = String::from_utf8_lossy(bytes);
            sheet
                .write_string(row, col, text.as_ref())
                .map_err(xlsx_write_error)?;
        }
        _ => {
            text_buf.clear();
            write_text(inner, value, TextStyle::Plain, text_buf);
            let text = String::from_utf8_lossy(text_buf);
            sheet
                .write_string(row, col, text.as_ref())
                .map_err(xlsx_write_error)?;
        }
    }
    Ok(())
}

fn xlsx_write_error(error: rust_xlsxwriter::XlsxError) -> Error {
    Error::new(
        ErrorCode::FormatError,
        format!("Cannot write XLSX output: {error}"),
    )
}
