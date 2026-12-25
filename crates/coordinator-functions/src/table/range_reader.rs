/*!
 * Coalescing HTTP Range `Read + Seek` adapter for random-access columnar, spreadsheet, and
 * archive formats (Parquet, Arrow IPC File, XLSX, ZIP, 7Z).
 *
 * Random-access readers typically probe the trailing bytes for a footer or central directory,
 * then scan selected byte ranges. Pre-fetching the trailing `128 KiB` on the first tail seek
 * collapses footer discovery into one remote HTTP Range GET, and a `1 MiB` forward read-ahead
 * window coalesces small sequential reads while tracking buffer RAM through [`MemoryTracker`].
 */

use std::io::{self, Read, Seek, SeekFrom};
use std::ops::Range;
use std::sync::Arc;

use coordinator_memory::{MemoryTracker, Reservation};
use coordinator_types::Result;

use crate::object_storage::ObjectStorageClient;
use crate::table::StatementCheck;

const TAIL_PREFETCH_BYTES: u64 = 128 * 1024;
const READ_AHEAD_BYTES: u64 = 1024 * 1024;

/**
 * Byte-range backend shared by object-storage (`s3()`/`r2()`) and HTTP (`url()`) random-access
 * readers.
 */
pub(crate) trait RangeByteSource: Send + Sync {
    /**
     * Fetch the half-open byte range `range` (`start..end`).
     *
     * # Errors
     *
     * Returns transport, authorization, timeout, or protocol errors with their original code.
     */
    fn read_range(&self, range: Range<u64>) -> Result<Vec<u8>>;
}

struct ObjectStorageRangeSource {
    client: Arc<dyn ObjectStorageClient>,
    key: String,
}

impl RangeByteSource for ObjectStorageRangeSource {
    fn read_range(&self, range: Range<u64>) -> Result<Vec<u8>> {
        self.client.get_range(&self.key, range)
    }
}

/** Buffered `Read + Seek` over one immutable remote resource via HTTP Range GETs. */
pub(crate) struct BufferedRangeReader {
    source: Arc<dyn RangeByteSource>,
    len: u64,
    pos: u64,
    window_start: u64,
    window: Vec<u8>,
    tail_start: u64,
    tail: Vec<u8>,
    memory: MemoryTracker,
    held: Reservation,
    check: Option<StatementCheck>,
}

impl BufferedRangeReader {
    /** Create a range reader for an object-storage `key` whose total byte size `len` is known. */
    pub(crate) fn new(
        client: Arc<dyn ObjectStorageClient>,
        key: String,
        len: u64,
        memory: &MemoryTracker,
        check: Option<StatementCheck>,
    ) -> Self {
        Self::from_source(
            Arc::new(ObjectStorageRangeSource { client, key }),
            len,
            memory,
            check,
        )
    }

    /** Create a range reader over any [`RangeByteSource`] with known total length `len`. */
    pub(crate) fn from_source(
        source: Arc<dyn RangeByteSource>,
        len: u64,
        memory: &MemoryTracker,
        check: Option<StatementCheck>,
    ) -> Self {
        Self {
            source,
            len,
            pos: 0,
            window_start: 0,
            window: Vec::new(),
            tail_start: len,
            tail: Vec::new(),
            memory: memory.clone(),
            held: Reservation::new(memory),
            check,
        }
    }

    fn update_reservation(&mut self) -> io::Result<()> {
        let total = (self.window.capacity() + self.tail.capacity()) as u64;
        let current = self.held.bytes();
        if total > current {
            self.held.grow(total - current).map_err(io::Error::other)?;
        } else if current > total {
            self.held.shrink(current - total);
        }
        Ok(())
    }

    fn check_cancelled(&self) -> io::Result<()> {
        if let Some(check) = &self.check {
            check.check().map_err(io::Error::other)?;
        }
        Ok(())
    }

    fn serve_from_cache(&mut self, buf: &mut [u8]) -> Option<usize> {
        let pos = self.pos;
        if !self.tail.is_empty()
            && pos >= self.tail_start
            && pos < self.tail_start + self.tail.len() as u64
        {
            let off = (pos - self.tail_start) as usize;
            let avail = &self.tail[off..];
            let n = avail.len().min(buf.len());
            buf[..n].copy_from_slice(&avail[..n]);
            self.pos += n as u64;
            return Some(n);
        }
        if !self.window.is_empty()
            && pos >= self.window_start
            && pos < self.window_start + self.window.len() as u64
        {
            let off = (pos - self.window_start) as usize;
            let avail = &self.window[off..];
            let n = avail.len().min(buf.len());
            buf[..n].copy_from_slice(&avail[..n]);
            self.pos += n as u64;
            return Some(n);
        }
        None
    }
}

impl Read for BufferedRangeReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() || self.pos >= self.len {
            return Ok(0);
        }
        if let Some(n) = self.serve_from_cache(buf) {
            return Ok(n);
        }
        self.check_cancelled()?;

        let remaining = self.len - self.pos;
        let in_tail_zone = self.len > 0 && self.pos >= self.len.saturating_sub(TAIL_PREFETCH_BYTES);
        if in_tail_zone && self.tail.is_empty() {
            let start = self.len.saturating_sub(TAIL_PREFETCH_BYTES);
            let mut prefetch_held = Reservation::new(&self.memory);
            prefetch_held
                .grow(self.len - start)
                .map_err(io::Error::other)?;
            let bytes = self
                .source
                .read_range(start..self.len)
                .map_err(io::Error::other)?;
            self.tail_start = start;
            self.tail = bytes;
            drop(prefetch_held);
            self.update_reservation()?;
            return Ok(self.serve_from_cache(buf).unwrap_or(0));
        }

        // Large single read (larger than the read-ahead window): fetch directly to avoid double
        // buffering, while reserving the transient response buffer against `MemoryTracker`.
        let want = (buf.len() as u64).min(remaining);
        if want >= READ_AHEAD_BYTES {
            let mut transient_held = Reservation::new(&self.memory);
            transient_held.grow(want).map_err(io::Error::other)?;
            let end = self.pos + want;
            let bytes = self
                .source
                .read_range(self.pos..end)
                .map_err(io::Error::other)?;
            let n = bytes.len().min(buf.len());
            buf[..n].copy_from_slice(&bytes[..n]);
            self.pos += n as u64;
            return Ok(n);
        }

        let end = (self.pos + READ_AHEAD_BYTES.max(want)).min(self.len);
        let mut fetch_held = Reservation::new(&self.memory);
        fetch_held.grow(end - self.pos).map_err(io::Error::other)?;
        let bytes = self
            .source
            .read_range(self.pos..end)
            .map_err(io::Error::other)?;
        self.window_start = self.pos;
        self.window = bytes;
        drop(fetch_held);
        self.update_reservation()?;
        Ok(self.serve_from_cache(buf).unwrap_or(0))
    }
}

impl Seek for BufferedRangeReader {
    fn seek(&mut self, style: SeekFrom) -> io::Result<u64> {
        let target: i128 = match style {
            SeekFrom::Start(offset) => offset as i128,
            SeekFrom::End(delta) => (self.len as i128) + (delta as i128),
            SeekFrom::Current(delta) => (self.pos as i128) + (delta as i128),
        };
        let pos = u64::try_from(target).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid seek to a negative or overflowing position",
            )
        })?;
        self.pos = pos;
        Ok(self.pos)
    }
}
