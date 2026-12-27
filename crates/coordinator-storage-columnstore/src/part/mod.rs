/*!
 * Parts: the immutable directories a table's rows live in, each sorted by the table's
 * sorting key. [`writer::PartWriter`] writes one granule at a time; [`reader::PartReader`]
 * reads the granules a scan or a merge asks for. The layout is in the
 * [crate documentation](crate#parts).
 */

pub mod meta;
pub mod name;
pub(crate) mod projection;
pub mod reader;
pub(crate) mod skipping;
pub mod writer;

#[cfg(test)]
mod tests;

pub use name::PartName;

/** The name of a part's `meta` file. */
pub const META_FILE: &str = "meta";

/** The name of a part's primary index file. */
pub const PRIMARY_FILE: &str = "primary.idx";

/** The name of a part's delete mask file, there only when its mask removes rows. */
pub const MASK_FILE: &str = "mask";

/** The name of a part's sparse update file, there only when a lightweight update changes rows. */
pub const PATCH_FILE: &str = "patch";

/** The granules whose marks one block of a marks file holds; the last block may hold fewer. */
pub const MARKS_PER_BLOCK: u64 = 1024;

/** The bytes of one mark: two `u64`, little-endian. */
pub const MARK_SIZE: usize = 16;

/**
 * Where a granule of one stream starts: the offset of the compressed block in the
 * stream's file, and the offset in that block's decompressed data.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mark {
    /** The file offset of the block. */
    pub block: u64,
    /** The offset in the block's decompressed data. */
    pub offset: u64,
}

/** The directory of table `table_id` in the database's file store. */
pub fn table_dir(table_id: u128) -> String {
    coordinator_types::table_data_path(table_id)
}

/** The directory `name` (a part name or a temporary one) of table `table_id`. */
pub fn part_dir(table_id: u128, name: &str) -> String {
    format!("{}/{name}", table_dir(table_id))
}

/**
 * The longest name a column's files take from the column's escaped name: a longer one is replaced by a hash of the name, since a file
 * system refuses names past 255 bytes and a stream adds to the name.
 */
const MAX_FILE_STEM_LEN: usize = 127;

/**
 * The stem of a column's file names: the column's name with every byte but ASCII letters,
 * digits, and `_` as `%XX`, so a name of any characters
 * makes one valid file name (`a b` is `a%20b`, the `Nested` member `n.x` is `n%2Ex`). A stem
 * longer than [`MAX_FILE_STEM_LEN`] is the 128-bit FNV-1a hash of the name in hexadecimal.
 *
 * # Examples
 *
 * ```ignore
 * assert_eq!(column_stem("a b"), "a%20b");
 * assert_eq!(column_stem("n.x"), "n%2Ex");
 * assert_eq!(column_stem(&"é".repeat(40)).len(), 32);
 * ```
 */
pub fn column_stem(name: &str) -> String {
    let mut stem = String::with_capacity(name.len());
    for &byte in name.as_bytes() {
        if byte.is_ascii_alphanumeric() || byte == b'_' {
            stem.push(byte as char);
        } else {
            stem.push_str(&format!("%{byte:02X}"));
        }
    }
    if stem.len() <= MAX_FILE_STEM_LEN {
        return stem;
    }
    // The hash must never change: it names files on disk.
    let mut hash: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
    for &byte in name.as_bytes() {
        hash ^= u128::from(byte);
        hash = hash.wrapping_mul(0x0000_0000_0100_0000_0000_0000_0000_013b);
    }
    format!("{hash:032x}")
}

/**
 * The file of the stream `path` of the column named `column`: `<stem>.bin` for the column's
 * values, `<stem>.<path>.bin` for another stream (`a%20b.null.bin`). A stem holds no dot, so
 * the file of a stream never equals another column's.
 */
pub fn stream_file(column: &str, path: &str) -> String {
    let stem = column_stem(column);
    if path.is_empty() {
        format!("{stem}.bin")
    } else {
        format!("{stem}.{path}.bin")
    }
}

/** The marks file of the column named `column`: `<stem>.mrk`. */
pub fn marks_file(column: &str) -> String {
    format!("{}.mrk", column_stem(column))
}

/**
 * The trained ZSTD dictionary file of stream `path` of column `column`: `<stem>.zdict` for
 * the column's primary stream, or `<stem>.<path>.zdict` for a named sub-stream.
 */
pub fn dict_file(column: &str, path: &str) -> String {
    let stem = column_stem(column);
    if path.is_empty() {
        format!("{stem}.zdict")
    } else {
        format!("{stem}.{path}.zdict")
    }
}
