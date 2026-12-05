/*! Neutral borrowed output batches, sinks, and finalization shared by format writers. */

use std::io::{Seek, Write};

use coordinator_types::{Error, ErrorCode, Result, Row};

use crate::input::InputColumn;

/** One borrowed result batch; no protocol or client result-set type crosses this boundary. */
#[derive(Clone, Copy, Debug)]
pub struct OutputBatch<'a> {
    pub columns: &'a [InputColumn],
    pub rows: &'a [Row],
    /** Zero-based index of the first row in the complete result. */
    pub first_row: usize,
}

impl<'a> OutputBatch<'a> {
    /** Validate that every row has exactly the result schema's width. */
    pub fn new(columns: &'a [InputColumn], rows: &'a [Row]) -> Result<Self> {
        if rows.iter().any(|row| row.len() != columns.len()) {
            return Err(Error::new(
                ErrorCode::ColumnCountMismatch,
                "Output row width differs from its result schema",
            ));
        }
        Ok(Self {
            columns,
            rows,
            first_row: 0,
        })
    }

    /** Set the row position used by numbered output and header emission. */
    pub fn at(mut self, first_row: usize) -> Self {
        self.first_row = first_row;
        self
    }
}

/** A direct byte destination for incremental output formats. */
pub trait OutputSink: Write + Send {}
impl<T: Write + Send> OutputSink for T {}

/** A sink that records whether any response bytes were successfully committed. */
pub struct CountingSink<'a> {
    inner: &'a mut dyn OutputSink,
    written: usize,
}

impl<'a> CountingSink<'a> {
    pub fn new(inner: &'a mut dyn OutputSink) -> Self {
        Self { inner, written: 0 }
    }

    pub fn written(&self) -> usize {
        self.written
    }
}

impl Write for CountingSink<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let written = self.inner.write(bytes)?;
        self.written += written;
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

/** A seekable destination required by file-footed formats such as Arrow IPC file mode. */
pub trait SeekableOutputSink: OutputSink + Seek {}
impl<T: OutputSink + Seek> SeekableOutputSink for T {}

/** The incremental contract implemented by each output format writer. */
pub trait OutputWriter {
    /** Encode one bounded borrowed batch without buffering the complete result. */
    fn write_batch(&mut self, batch: OutputBatch<'_>) -> Result<()>;

    /** Finish trailers and footers exactly once; no more batches may follow. */
    fn finish(&mut self) -> Result<()>;
}

/** Finalization state reusable by writers that emit a trailer or footer. */
#[derive(Debug, Default)]
pub struct OutputState {
    finished: bool,
}

impl OutputState {
    /** Reject a batch that arrives after finalization. */
    pub fn check_open(&self) -> Result<()> {
        if self.finished {
            return Err(Error::internal("output format writer is already finalized"));
        }
        Ok(())
    }

    /** Run `finalize` once, rejecting every later call even if the first one failed. */
    pub fn finish_once(&mut self, finalize: impl FnOnce() -> Result<()>) -> Result<()> {
        if self.finished {
            return Err(Error::internal("output format writer finalized twice"));
        }
        self.finished = true;
        finalize()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_types::{DataType, Value};
    use std::io::Cursor;

    struct Writer {
        state: OutputState,
        rows: usize,
        finished: usize,
    }

    impl OutputWriter for Writer {
        fn write_batch(&mut self, batch: OutputBatch<'_>) -> Result<()> {
            self.state.check_open()?;
            self.rows += batch.rows.len();
            Ok(())
        }

        fn finish(&mut self) -> Result<()> {
            self.state.finish_once(|| {
                self.finished += 1;
                Ok(())
            })
        }
    }

    #[test]
    fn batches_validate_width_and_remain_bounded_borrows() {
        let columns = [InputColumn::new("id", DataType::UInt8)];
        let error =
            OutputBatch::new(&columns, &[vec![Value::UInt64(1), Value::UInt64(2)]]).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::ColumnCountMismatch);

        let rows = [vec![Value::UInt64(1)], vec![Value::UInt64(2)]];
        let first = OutputBatch::new(&columns, &rows[..1]).unwrap();
        let second = OutputBatch::new(&columns, &rows[1..]).unwrap();
        let mut writer = Writer {
            state: OutputState::default(),
            rows: 0,
            finished: 0,
        };
        writer.write_batch(first).unwrap();
        writer.write_batch(second).unwrap();
        writer.finish().unwrap();
        assert_eq!((writer.rows, writer.finished), (2, 1));
        let error = writer.finish().unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::InternalError);
        let error = writer.write_batch(first).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::InternalError);
    }

    #[test]
    fn direct_and_seekable_sinks_use_standard_io() {
        let mut direct = Vec::new();
        let mut counted = CountingSink::new(&mut direct);
        counted.write_all(b"rows").unwrap();
        assert_eq!(counted.written(), 4);
        assert_eq!(direct, b"rows");

        fn accept_seekable<T: SeekableOutputSink>(_: &mut T) {}
        let mut seekable = Cursor::new(Vec::new());
        accept_seekable(&mut seekable);
        seekable.write_all(b"rows").unwrap();
        seekable.seek(std::io::SeekFrom::Start(0)).unwrap();
        assert_eq!(seekable.into_inner(), b"rows");
    }
}
