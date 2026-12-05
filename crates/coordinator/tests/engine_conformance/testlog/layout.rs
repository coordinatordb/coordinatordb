/*!
 * The layout of a `TestLog` table: the paths of its files, its record of what they hold
 * ([`Sizes`]), and the data of a column block. See the [module documentation](super) for
 * the picture.
 */

use coordinator_blocks::{BlockHeader, HEADER_SIZE, Method, read_block, write_block};
use coordinator_catalog::TableDef;
use coordinator_columns::{decode_column, encode_column};
use coordinator_files::{FileStore, StoreFile};
use coordinator_types::{DataType, Error, Result, Value};

use super::settings::MAX_BLOCK_ROWS_LIMIT;

/** The file, inside a table's directory, of the table's [`Sizes`]. */
pub const SIZES_FILE: &str = "sizes";

/** The length of the row count that starts the data of every column block. */
const ROW_COUNT_SIZE: usize = 4;

pub fn table_dir(table_id: u128) -> String {
    coordinator_types::table_data_path(table_id)
}

/** The file name, inside its table's directory, of the column at `position`. */
pub fn column_file_name(position: usize) -> String {
    format!("c{position}.bin")
}

/**
 * The store path of the file of the column at `position` of table `table_id`.
 *
 * # Examples
 *
 * ```ignore
 * assert_eq!(column_path(12, 0), "12/c0.bin");
 * ```
 */
pub fn column_path(table_id: u128, position: usize) -> String {
    format!("{}/{}", table_dir(table_id), column_file_name(position))
}

/** The store path of the [`Sizes`] of table `table_id`. */
pub fn sizes_path(table_id: u128) -> String {
    format!("{}/{SIZES_FILE}", table_dir(table_id))
}

pub fn stored_columns(table: &TableDef) -> Vec<(usize, DataType)> {
    (0..table.columns.len())
        .filter(|&position| table.stores_column(position))
        .map(|position| (position, table.columns[position].data_type.clone()))
        .collect()
}

/**
 * The sizes of a table's files: its record of what they hold, and what the write state of a
 * statement tracks as it appends.
 *
 * Encoded as `rows`, then each of `lens`, every one a `u64`, little-endian.
 *
 * # Examples
 *
 * ```ignore
 * let sizes = Sizes { rows: 3, lens: vec![40, 52] };
 * assert_eq!(Sizes::decode(Some(&sizes.encode()), 2)?, sizes);
 * assert_eq!(Sizes::decode(None, 2)?, Sizes::empty(2)); // nothing recorded yet
 * ```
 */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sizes {
    /** The number of rows in every column file. */
    pub rows: u64,
    /** The length in bytes of each stored column's file, in column order. */
    pub lens: Vec<u64>,
}

impl Sizes {
    /** The sizes of a table of `columns` stored columns that holds no row. */
    pub fn empty(columns: usize) -> Sizes {
        Sizes {
            rows: 0,
            lens: vec![0; columns],
        }
    }

    /** The record as it is stored. */
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(8 * (1 + self.lens.len()));
        out.extend_from_slice(&self.rows.to_le_bytes());
        for len in &self.lens {
            out.extend_from_slice(&len.to_le_bytes());
        }
        out
    }

    /**
     * The record of table `table_id` of `columns` stored columns; empty sizes when it has none
     * yet.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when the record is damaged; `IO_ERROR` when it cannot be read.
     */
    pub fn read(files: &dyn FileStore, table_id: u128, columns: usize) -> Result<Sizes> {
        let path = sizes_path(table_id);
        if !files.exists(&path)? {
            return Ok(Sizes::empty(columns));
        }
        let file = files.open(&path)?;
        let mut bytes = vec![0; file.len()? as usize];
        file.read_exact_at(&mut bytes, 0)?;
        Sizes::decode(Some(&bytes), columns)
    }

    /**
     * Make these the record of table `table_id`: written beside it and renamed over it, each
     * step durable, so a reader finds the old record or the new one whole. This publishes
     * what the column files hold up to these sizes.
     *
     * # Errors
     *
     * `IO_ERROR` when a step fails: the old record stays.
     */
    pub fn write(&self, files: &dyn FileStore, table_id: u128) -> Result<()> {
        let path = sizes_path(table_id);
        let tmp = format!("{path}.tmp");
        let file = files.create(&tmp)?;
        file.write_all_at(&self.encode(), 0)?;
        file.sync()?;
        files.rename(&tmp, &path)?;
        files.sync_dir(&table_dir(table_id))
    }

    /**
     * The sizes `record` holds for a table of `columns` stored columns; empty ones when
     * nothing was recorded.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when the record is not `8 * (1 + columns)` bytes long.
     */
    pub fn decode(record: Option<&[u8]>, columns: usize) -> Result<Sizes> {
        let Some(bytes) = record else {
            return Ok(Sizes::empty(columns));
        };
        if bytes.len() != 8 * (1 + columns) {
            return Err(Error::format(format!(
                "the {SIZES_FILE} record of a table of {columns} stored columns is {} bytes long, not {}",
                bytes.len(),
                8 * (1 + columns)
            )));
        }
        let mut words = bytes
            .as_chunks::<8>()
            .0
            .iter()
            .map(|word| u64::from_le_bytes(*word));
        let rows = words.next().expect("the record holds the row count");
        Ok(Sizes {
            rows,
            lens: words.collect(),
        })
    }
}

/**
 * Append the block of a column, `values` of `ty`, to `out`: the row count, then the
 * column's bytes, LZ4-compressed and checksummed.
 *
 * # Arguments
 *
 * * `ty` - The column's type.
 * * `values` - The rows of the block, at most [`MAX_BLOCK_ROWS_LIMIT`].
 * * `data` - A scratch buffer for the uncompressed data; its content is replaced.
 * * `out` - The buffer the block is appended to.
 *
 * # Errors
 *
 * `INTERNAL_ERROR` when a value is not one of `ty`, when there are more rows than a
 * block holds, or when the column is too large for a block: the statement hands typed
 * values, and the engine cuts its blocks, so each is a bug.
 */
pub fn write_column_block(
    ty: &DataType,
    values: &[Value],
    data: &mut Vec<u8>,
    out: &mut Vec<u8>,
) -> Result<()> {
    let rows = u32::try_from(values.len())
        .ok()
        .filter(|&rows| rows as usize <= MAX_BLOCK_ROWS_LIMIT)
        .ok_or_else(|| {
            Error::internal(format!(
                "a block of {} rows, more than a block holds",
                values.len()
            ))
        })?;
    data.clear();
    data.extend_from_slice(&rows.to_le_bytes());
    encode_column(ty, values, data)?;
    write_block(Method::Lz4, data, out)
}

/**
 * Read the block at `offset` of a column file whose recorded content ends at `end`, and
 * decode its rows.
 *
 * # Arguments
 *
 * * `file` - The column file.
 * * `offset` - Where the block starts; below `end`.
 * * `end` - The file's recorded length: the block must end at or before it.
 * * `ty` - The column's type.
 * * `raw` - A scratch buffer for the block as stored; its content is replaced.
 * * `data` - A scratch buffer for the block's data; its content is replaced.
 *
 * # Returns
 *
 * The block's length in the file, and its rows.
 *
 * # Errors
 *
 * * `FORMAT_ERROR` - the block runs past `end` or the file, its data is too short to
 *   hold the row count, holds more rows than a block may, or is not a column of `ty`.
 * * `CHECKSUM_DOESNT_MATCH`, `CANNOT_DECOMPRESS` - the block is not the one written.
 * * `IO_ERROR` - the file cannot be read.
 */
pub fn read_column_block(
    file: &dyn StoreFile,
    offset: u64,
    end: u64,
    ty: &DataType,
    raw: &mut Vec<u8>,
    data: &mut Vec<u8>,
) -> Result<(u64, Vec<Value>)> {
    let past_end = |len: u64| {
        Error::format(format!(
            "a block of {len} bytes at byte {offset} runs past the recorded end, byte {end}"
        ))
    };
    if end - offset < HEADER_SIZE as u64 {
        return Err(past_end(end - offset));
    }
    raw.clear();
    raw.resize(HEADER_SIZE, 0);
    file.read_exact_at(raw, offset)?;
    let len = BlockHeader::read(raw)?.block_len() as u64;
    if len > end - offset {
        return Err(past_end(len));
    }
    raw.resize(len as usize, 0);
    file.read_exact_at(&mut raw[HEADER_SIZE..], offset + HEADER_SIZE as u64)?;
    data.clear();
    read_block(raw, data)?;
    let Some((count, column)) = data.split_first_chunk::<ROW_COUNT_SIZE>() else {
        return Err(Error::format(format!(
            "the block at byte {offset} holds {} bytes, no row count",
            data.len()
        )));
    };
    let rows = u32::from_le_bytes(*count) as usize;
    // No block is written with more rows; a larger count is damage, and is refused before
    // it sizes an allocation.
    if rows == 0 || rows > MAX_BLOCK_ROWS_LIMIT {
        return Err(Error::format(format!(
            "the block at byte {offset} claims {rows} rows"
        )));
    }
    Ok((len, decode_column(ty, rows, column)?))
}
