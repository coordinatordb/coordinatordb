/*!
 * Delete masks: which rows of a part a `DELETE` or an `UPDATE` removed. A part stays as
 * it was written; its mask lists the numbers of its removed rows (0 is its first row) as
 * a 64-bit Roaring bitmap (the `roaring` crate's `RoaringTreemap`), as the deletion
 * vectors of Delta Lake and Iceberg v3 do. A bitmap of a few removed rows takes a few
 * bytes, and one of every row of a granule a few bytes more, so a mask stays small
 * against its part however the removed rows lie.
 *
 * A part's mask is the file `mask` in its directory, there only when it removes rows. A
 * statement that removes rows of a part writes a new version of the part, `all_a_b_l_N`: a
 * directory of hard links to the old one's files, with the union of the old mask and its own
 * removals as its `mask`, and a `meta` that counts them. The old part stays as it is, so a
 * reader that holds it never sees a removal made after it started.
 *
 * ```text
 * blocks (coordinator_blocks: CRC32C, LZ4, at most MASK_BLOCK_BYTES of data each) whose
 * data, one after another, is
 *   u8      version (1)
 *   bytes   the removed rows' numbers in the portable format of 64-bit Roaring bitmaps
 *           (RoaringTreemap::serialize_into)
 * ```
 */

use std::io::{self, Read, Write};

use coordinator_blocks::{BlockHeader, HEADER_SIZE, Method, read_block, write_block};
use coordinator_files::{FileStore, StoreFile};
use coordinator_types::{Error, Result};
use roaring::RoaringTreemap;

/** The version byte the data of a mask file starts with. */
const MASK_VERSION: u8 = 1;

/**
 * The most data one block of a mask file holds: 1 MiB, so a reader decompresses no more at a time.
 */
pub const MASK_BLOCK_BYTES: usize = 1 << 20;

/**
 * Write `rows`, the removed rows of a part, as the new mask file `path`, durable when `sync`.
 *
 * The bitmap is serialized straight into blocks ([`BlockWriter`]), so writing a mask
 * takes two blocks of memory beside it however large it is.
 *
 * # Returns
 *
 * The file's length.
 *
 * # Errors
 *
 * `IO_ERROR` from the file store; the file is in a temporary directory, which the caller
 * removes.
 *
 * # Examples
 *
 * ```ignore
 * let rows = RoaringTreemap::from_iter([3u64, 4, 90]);
 * write_mask(files, "store/000/00000000-0000-0000-0000-000000000007/tmp_mutate_all_1_1_0_2/mask", &rows, false)?;
 * assert_eq!(read_mask(files, "store/000/00000000-0000-0000-0000-000000000007/tmp_mutate_all_1_1_0_2/mask", 100, 3)?, rows);
 * ```
 */
pub fn write_mask(
    files: &dyn FileStore,
    path: &str,
    rows: &RoaringTreemap,
    sync: bool,
) -> Result<u64> {
    let context = |e: Error| e.with_context(format_args!("mask file {path}"));
    let mut out = BlockWriter {
        file: files.create(path).map_err(context)?,
        data: Vec::new(),
        block: Vec::new(),
        written: 0,
        failed: None,
    };
    let serialized = out
        .write_all(&[MASK_VERSION])
        .and_then(|()| rows.serialize_into(&mut out));
    if let Err(e) = serialized {
        return Err(context(out.failed.take().unwrap_or_else(|| {
            Error::internal(format!("cannot serialize a mask: {e}"))
        })));
    }
    out.finish_block().map_err(context)?;
    if sync {
        out.file.sync().map_err(context)?;
    }
    Ok(out.written)
}

/**
 * Read the mask file `path` of a part of `part_rows` rows, whose `meta` says the mask
 * holds `deleted` rows.
 *
 * The bitmap is deserialized straight from the blocks ([`BlockReader`]), so reading a
 * mask takes two blocks of memory beside it however large it is.
 *
 * # Errors
 *
 * * `IO_ERROR` - the file is missing or cannot be read.
 * * `CHECKSUM_DOESNT_MATCH`, `CANNOT_DECOMPRESS` - a block is damaged.
 * * `FORMAT_ERROR` - the file ends inside a block, its data is not a mask, holds a row
 *   number past the part's rows, or holds another number of rows than the `meta` says.
 */
pub fn read_mask(
    files: &dyn FileStore,
    path: &str,
    part_rows: u64,
    deleted: u64,
) -> Result<RoaringTreemap> {
    let context = |e: Error| e.with_context(format_args!("mask file {path}"));
    let file = files.open(path).map_err(context)?;
    let len = file.len().map_err(context)?;
    let mut input = BlockReader {
        file,
        len,
        next: 0,
        raw: Vec::new(),
        data: Vec::new(),
        at: 0,
        failed: None,
    };
    decode(&mut input, part_rows, deleted).map_err(context)
}

/**
 * The mask the data of a mask file holds ([`read_mask`]).
 *
 * # Errors
 *
 * The errors of reading `input`'s blocks; `FORMAT_ERROR` when its data is not the data of
 * a mask of `deleted` of `part_rows` rows.
 */
fn decode(input: &mut BlockReader, part_rows: u64, deleted: u64) -> Result<RoaringTreemap> {
    // A failed read of a block is the error it recorded; any other is the data's.
    let failed = |input: &mut BlockReader, what: String| {
        input.failed.take().unwrap_or_else(|| Error::format(what))
    };
    let mut version = [0];
    if input.read_exact(&mut version).is_err() {
        return Err(failed(input, "the mask is empty".to_string()));
    }
    if version[0] != MASK_VERSION {
        return Err(Error::format(format!("mask version {}", version[0])));
    }
    let rows = match RoaringTreemap::deserialize_from(&mut *input) {
        Ok(rows) => rows,
        Err(e) => return Err(failed(input, format!("the mask is damaged: {e}"))),
    };
    if !input.at_end() {
        return Err(Error::format("data follows the mask"));
    }
    if rows.max().is_some_and(|last| last >= part_rows) {
        return Err(Error::format(format!(
            "the mask removes row {} of a part of {part_rows} rows",
            rows.max().unwrap_or_default()
        )));
    }
    if rows.len() != deleted {
        return Err(Error::format(format!(
            "the mask removes {} rows, its part's record {deleted}",
            rows.len()
        )));
    }
    Ok(rows)
}

/**
 * The data of a mask file being written, as an [`io::Write`] for
 * `RoaringTreemap::serialize_into`: it collects what it is given into blocks of
 * [`MASK_BLOCK_BYTES`] and appends each to the file once full.
 */
struct BlockWriter {
    file: Box<dyn StoreFile>,
    /** The data of the block being filled. */
    data: Vec<u8>,
    /** Scratch for one compressed block. */
    block: Vec<u8>,
    /** The bytes written so far: where the next block goes. */
    written: u64,
    /**
     * The error that failed a write, with its code: `io::Write` carries only an
     * `io::Error`, which [`write_mask`] replaces with this one.
     */
    failed: Option<Error>,
}

impl BlockWriter {
    /** Append the block being filled to the file, if it holds anything. */
    fn finish_block(&mut self) -> Result<()> {
        if self.data.is_empty() {
            return Ok(());
        }
        self.block.clear();
        write_block(Method::Lz4, &self.data, &mut self.block)?;
        self.file.write_all_at(&self.block, self.written)?;
        self.written += self.block.len() as u64;
        self.data.clear();
        Ok(())
    }
}

impl io::Write for BlockWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = buf.len().min(MASK_BLOCK_BYTES - self.data.len());
        self.data.extend_from_slice(&buf[..n]);
        if self.data.len() == MASK_BLOCK_BYTES
            && let Err(e) = self.finish_block()
        {
            self.failed = Some(e);
            return Err(io::Error::other("a block of the mask file was not written"));
        }
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/**
 * The data of a mask file, as an [`io::Read`] for `RoaringTreemap::deserialize_from`: it
 * reads, checks and decompresses one block at a time.
 */
struct BlockReader {
    file: Box<dyn StoreFile>,
    /** The file's length; nothing past it is read. */
    len: u64,
    /** The file offset of the next block. */
    next: u64,
    /** Scratch for one compressed block. */
    raw: Vec<u8>,
    /** The data of the block being read. */
    data: Vec<u8>,
    /** How much of `data` has been read. */
    at: usize,
    /**
     * The error that failed a read, with its code: `io::Read` carries only an
     * `io::Error`, which [`decode`] replaces with this one.
     */
    failed: Option<Error>,
}

impl BlockReader {
    /** Whether every byte of the file's data has been read. */
    fn at_end(&self) -> bool {
        self.at == self.data.len() && self.next == self.len
    }

    /**
     * Read the block at `next` in place of the one read.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when the file ends inside the block; the errors of reading it.
     */
    fn read_next(&mut self) -> Result<()> {
        let mut head = [0; HEADER_SIZE];
        if self.next + HEADER_SIZE as u64 > self.len {
            return Err(Error::format(format!(
                "the file ends inside a block header at {}",
                self.next
            )));
        }
        self.file.read_exact_at(&mut head, self.next)?;
        let size = BlockHeader::read(&head)?.block_len() as u64;
        if self.next + size > self.len {
            return Err(Error::format(format!(
                "a block at {} runs past the file's {} bytes",
                self.next, self.len
            )));
        }
        self.raw.resize(size as usize, 0);
        self.file.read_exact_at(&mut self.raw, self.next)?;
        self.data.clear();
        self.at = 0;
        read_block(&self.raw, &mut self.data)?;
        self.next += size;
        Ok(())
    }
}

impl io::Read for BlockReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        while self.at == self.data.len() {
            if self.next == self.len {
                return Ok(0);
            }
            if let Err(e) = self.read_next() {
                self.failed = Some(e);
                return Err(io::Error::other("a block of the mask file was not read"));
            }
        }
        let n = buf.len().min(self.data.len() - self.at);
        buf[..n].copy_from_slice(&self.data[self.at..self.at + n]);
        self.at += n;
        Ok(n)
    }
}

/**
 * How many of the `rows` rows from row `start` of a part `mask` removes: what a granule
 * loses, and all of it when every row of the granule is removed.
 */
pub fn removed_in(mask: &RoaringTreemap, start: u64, rows: u64) -> u64 {
    mask.range_cardinality(start..start + rows)
}

/**
 * The rows a part's mask removes from the granule a reader holds, as offsets from the
 * granule's first row in ascending order. They are found once, when the granule is
 * loaded (one search of the mask), instead of looked up row by row, and stepped past as
 * the reader moves through the granule in order.
 *
 * # Examples
 *
 * ```ignore
 * let mask = RoaringTreemap::from_iter([3u64, 4, 9]);
 * let mut skips = GranuleSkips::default();
 * skips.load(Some(&mask), 0, 8);
 * assert_eq!(skips.next_kept(0), 0);
 * assert_eq!(skips.next_kept(3), 5);
 * assert_eq!(skips.left(5, 8), 3);
 * ```
 */
#[derive(Debug, Default)]
pub struct GranuleSkips {
    /** The removed rows of the granule, ascending. */
    removed: Vec<usize>,
    /** The first of `removed` at or past the reader's next row. */
    next: usize,
}

impl GranuleSkips {
    /** Take the rows `mask` removes (none without one) from the `rows` rows of the granule that starts at row `first` of the part. */
    pub fn load(&mut self, mask: Option<&RoaringTreemap>, first: u64, rows: usize) {
        self.removed.clear();
        self.next = 0;
        if let Some(mask) = mask {
            let end = first + rows as u64;
            let mut iter = mask.iter();
            iter.advance_to(first);
            self.removed.extend(
                iter.take_while(|&row| row < end)
                    .map(|row| (row - first) as usize),
            );
        }
    }

    /**
     * The first row from `row` on that the mask leaves. The reader asks with its next
     * row, in order: the row after the one this returned, or a later one this returned.
     */
    pub fn next_kept(&mut self, mut row: usize) -> usize {
        while self.removed.get(self.next) == Some(&row) {
            row += 1;
            self.next += 1;
        }
        row
    }

    /** Whether the mask removes no row of the granule. */
    pub fn is_empty(&self) -> bool {
        self.removed.is_empty()
    }

    /** How many of the granule's `rows` rows from `row`, the reader's next row, on the mask leaves. */
    pub fn left(&self, row: usize, rows: usize) -> u64 {
        (rows - row - (self.removed.len() - self.next)) as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator_files::MemFiles;
    use coordinator_types::ErrorCode;

    fn files() -> MemFiles {
        let files = MemFiles::new();
        files
            .create_dir("store/000/00000000-0000-0000-0000-000000000007")
            .unwrap();
        files
    }

    #[test]
    fn a_mask_round_trips_across_blocks() {
        let files = files();
        let sparse = RoaringTreemap::from_iter([0u64, 5, 1 << 40]);
        write_mask(
            &files,
            "store/000/00000000-0000-0000-0000-000000000007/a",
            &sparse,
            true,
        )
        .unwrap();
        assert_eq!(
            read_mask(
                &files,
                "store/000/00000000-0000-0000-0000-000000000007/a",
                (1 << 40) + 1,
                3
            )
            .unwrap(),
            sparse
        );
        // Every other row of 20 million: a bitmap of several megabytes, cut into blocks.
        let dense = RoaringTreemap::from_iter((0..20_000_000u64).step_by(2));
        assert!(dense.serialized_size() > 2 * MASK_BLOCK_BYTES);
        write_mask(
            &files,
            "store/000/00000000-0000-0000-0000-000000000007/b",
            &dense,
            true,
        )
        .unwrap();
        assert_eq!(
            read_mask(
                &files,
                "store/000/00000000-0000-0000-0000-000000000007/b",
                20_000_000,
                10_000_000
            )
            .unwrap(),
            dense
        );
        assert_eq!(removed_in(&dense, 10, 8), 4);
        // A damaged block past the first fails the read with its own code.
        let file = files
            .open("store/000/00000000-0000-0000-0000-000000000007/b")
            .unwrap();
        let len = file.len().unwrap();
        let mut last = [0];
        file.read_exact_at(&mut last, len - 1).unwrap();
        file.write_all_at(&[last[0] ^ 1], len - 1).unwrap();
        assert_eq!(
            read_mask(
                &files,
                "store/000/00000000-0000-0000-0000-000000000007/b",
                20_000_000,
                10_000_000
            )
            .unwrap_err()
            .error_code(),
            ErrorCode::ChecksumDoesntMatch
        );
        assert_eq!(removed_in(&sparse, 1, 4), 0);
    }

    #[test]
    fn a_granule_steps_past_its_removed_rows_in_order() {
        let mask = RoaringTreemap::from_iter([3u64, 4, 9, 10, 15, 1 << 33]);
        let mut skips = GranuleSkips::default();
        skips.load(Some(&mask), 8, 8);
        assert_eq!(
            skips.left(0, 8),
            5,
            "rows 9, 10 and 15 of rows 8..16 are removed"
        );
        assert_eq!(skips.next_kept(0), 0);
        assert_eq!(skips.next_kept(1), 3);
        assert_eq!(skips.left(3, 8), 4);
        assert_eq!(skips.next_kept(4), 4);
        assert_eq!(
            skips.next_kept(7),
            8,
            "the last row is removed: the granule is used up"
        );
        assert_eq!(skips.left(8, 8), 0);
        skips.load(None, 8, 8);
        assert_eq!((skips.next_kept(0), skips.left(0, 8)), (0, 8));
        skips.load(Some(&mask), 1 << 33, 4);
        assert_eq!((skips.next_kept(0), skips.left(1, 4)), (1, 3));
    }

    #[test]
    fn a_damaged_or_mismatched_mask_is_refused() {
        let files = files();
        let rows = RoaringTreemap::from_iter([1u64, 2, 3]);
        write_mask(
            &files,
            "store/000/00000000-0000-0000-0000-000000000007/m",
            &rows,
            true,
        )
        .unwrap();
        let code = |part_rows, deleted| {
            read_mask(
                &files,
                "store/000/00000000-0000-0000-0000-000000000007/m",
                part_rows,
                deleted,
            )
            .unwrap_err()
            .error_code()
        };
        assert_eq!(
            code(3, 3),
            ErrorCode::FormatError,
            "row 3 of a part of 3 rows"
        );
        assert_eq!(
            code(10, 4),
            ErrorCode::FormatError,
            "the record counts another number of rows"
        );
        assert_eq!(
            read_mask(
                &files,
                "store/000/00000000-0000-0000-0000-000000000007/none",
                10,
                3
            )
            .unwrap_err()
            .error_code(),
            ErrorCode::IoError
        );
        let file = files
            .open("store/000/00000000-0000-0000-0000-000000000007/m")
            .unwrap();
        let len = file.len().unwrap();
        let mut last = [0];
        file.read_exact_at(&mut last, len - 1).unwrap();
        file.write_all_at(&[last[0] ^ 1], len - 1).unwrap();
        assert_eq!(code(10, 3), ErrorCode::ChecksumDoesntMatch);
        // Data in one well-formed block, which is not a mask's.
        let data = |path: &str, bytes: &[u8]| {
            let mut block = Vec::new();
            write_block(Method::None, bytes, &mut block).unwrap();
            files.create(path).unwrap().write_all_at(&block, 0).unwrap();
            read_mask(&files, path, 10, 3).unwrap_err().error_code()
        };
        for (bytes, what) in [
            (vec![2u8, 0], "a version"),
            (vec![MASK_VERSION, 1, 2], "a damaged bitmap"),
            (vec![], "nothing"),
        ] {
            assert_eq!(
                data("store/000/00000000-0000-0000-0000-000000000007/d", &bytes),
                ErrorCode::FormatError,
                "{what}"
            );
        }
        let mut trailing = vec![MASK_VERSION];
        rows.serialize_into(&mut trailing).unwrap();
        trailing.push(0);
        assert_eq!(
            data(
                "store/000/00000000-0000-0000-0000-000000000007/d",
                &trailing
            ),
            ErrorCode::FormatError,
            "data after the bitmap"
        );
        // A file cut inside a block.
        write_mask(
            &files,
            "store/000/00000000-0000-0000-0000-000000000007/w",
            &rows,
            true,
        )
        .unwrap();
        let whole = files
            .open("store/000/00000000-0000-0000-0000-000000000007/w")
            .unwrap();
        let mut cut = vec![0; whole.len().unwrap() as usize - 1];
        whole.read_exact_at(&mut cut, 0).unwrap();
        files
            .create("store/000/00000000-0000-0000-0000-000000000007/cut")
            .unwrap()
            .write_all_at(&cut, 0)
            .unwrap();
        assert_eq!(
            read_mask(
                &files,
                "store/000/00000000-0000-0000-0000-000000000007/cut",
                10,
                3
            )
            .unwrap_err()
            .error_code(),
            ErrorCode::FormatError
        );
    }
}
