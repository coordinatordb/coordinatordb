/*!
 * Binary wire formats for the two-tier per-database container:
 * - `<db>-head.cdb` (segment 0): dual superblocks, checkpoint, embedded WAL, and metadata files (unbounded growth).
 * - `<db>-data-N.cdb` (segments 1..=N): table data segments rolling over at `max_segment_size` (default 1 GiB).
 */

use coordinator_types::{Error, ErrorCode, Result};

/** Built-in system database prefix; always present and never dropped. */
pub const SYSTEM_DB_PREFIX: &str = "system";

/** Primary lock and anchor file (`system-head.cdb`), held under exclusive OS flock. */
pub const PRIMARY_DB_FILE: &str = "system-head.cdb";

/** Logical segment id of the unbounded `<db>-head.cdb` file. */
pub const HEAD_SEGMENT_ID: u32 = 0;

/** Default maximum byte size of each `<db>-data-N.cdb` segment file (1 GiB). */
pub const DEFAULT_MAX_SEGMENT_SIZE: u64 = 1 << 30;

/** Minimum allowed data segment size (64 KiB), used primarily by tests and tiny configs. */
pub const MIN_SEGMENT_SIZE: u64 = 64 * 1024;

/** Fixed byte size of one superblock slot or data segment header. */
pub const HEADER_SIZE: u64 = 4096;

/** First data byte of `<db>-head.cdb` (immediately after Superblock Slot A and Slot B). */
pub const HEAD_DATA_OFFSET: u64 = HEADER_SIZE * 2;

/** First data byte of `<db>-data-N.cdb` data segments (`segment_id >= 1`). */
pub const DATA_SEGMENT_OFFSET: u64 = HEADER_SIZE;

const SUPERBLOCK_MAGIC: &[u8; 8] = b"CDBDAT01";
const SEGMENT_MAGIC: &[u8; 8] = b"CDBSEG01";
const CHECKPOINT_MAGIC: &[u8; 8] = b"CDBCHK01";
const WAL_RECORD_MAGIC: u32 = 0x4344_574C; // "CDWL"
const FORMAT_VERSION: u32 = 2;
const MAX_CHECKPOINT_EXTENTS: usize = 190;
const WAL_HEADER_SIZE: usize = 4 + 4 + 8 + 8; // magic + payload_len + generation + seq
const WAL_TRAILER_SIZE: usize = 4; // crc32c

/** Encode an arbitrary SQL database name into a filename-safe prefix (no `-` or `.`). */
pub fn encode_db_prefix(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for byte in name.bytes() {
        if byte.is_ascii_alphanumeric() || byte == b'_' {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/** Whether `prefix` is a valid encoded database filename prefix. */
pub fn is_valid_db_prefix(prefix: &str) -> bool {
    !prefix.is_empty()
        && prefix
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'%')
}

/** Format the head filename of database `prefix` (`<prefix>-head.cdb`). */
pub fn head_file_name(prefix: &str) -> String {
    format!("{prefix}-head.cdb")
}

/** Format the 1-based data segment filename of database `prefix` (`<prefix>-data-N.cdb`). */
pub fn data_segment_file_name(prefix: &str, segment_id: u32) -> String {
    debug_assert!(segment_id >= 1);
    format!("{prefix}-data-{segment_id}.cdb")
}

/** Format the filename of `segment_id` (`0` -> `<prefix>-head.cdb`, `>= 1` -> `<prefix>-data-N.cdb`). */
pub fn segment_file_name(prefix: &str, segment_id: u32) -> String {
    if segment_id == HEAD_SEGMENT_ID {
        head_file_name(prefix)
    } else {
        data_segment_file_name(prefix, segment_id)
    }
}

/** Parse `<prefix>-head.cdb` into its encoded database prefix, or `None` for other names. */
pub fn parse_head_file_name(name: &str) -> Option<&str> {
    let prefix = name.strip_suffix("-head.cdb")?;
    is_valid_db_prefix(prefix).then_some(prefix)
}

/** Parse `<prefix>-data-N.cdb` into `(prefix, segment_id)`, or `None` for other names. */
pub fn parse_data_segment_file_name(name: &str) -> Option<(&str, u32)> {
    let stem = name.strip_suffix(".cdb")?;
    let (prefix, digits) = stem.rsplit_once("-data-")?;
    if !is_valid_db_prefix(prefix)
        || digits.is_empty()
        || digits.starts_with('0')
        || !digits.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let id = digits.parse::<u32>().ok().filter(|&id| id >= 1)?;
    Some((prefix, id))
}

/** Whether `name` is any CoordinatorDB container file (`<db>-head.cdb` or `<db>-data-N.cdb`). */
pub fn is_container_file_name(name: &str) -> bool {
    parse_head_file_name(name).is_some() || parse_data_segment_file_name(name).is_some()
}

/** First usable data byte inside `segment_id` (`0` = head, `>= 1` = data segment). */
pub fn segment_data_offset(segment_id: u32) -> u64 {
    if segment_id == HEAD_SEGMENT_ID {
        HEAD_DATA_OFFSET
    } else {
        DATA_SEGMENT_OFFSET
    }
}

/** Whether virtual path `path` holds table data (stored in `<db>-data-N.cdb`) rather than head/metadata (`<db>-head.cdb`). */
pub fn is_data_path(path: &str) -> bool {
    path == "store" || path.starts_with("store/")
}

/** A contiguous physical byte range inside one segment file. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PhysExtent {
    pub segment_id: u32,
    pub phys_offset: u64,
    pub len: u64,
}

/** A logical-to-physical mapping slice of a virtual file. */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileExtent {
    pub logical_offset: u64,
    pub segment_id: u32,
    pub phys_offset: u64,
    pub len: u64,
}

/** Dual-slot superblock stored at byte 0 (Slot A) and byte 4096 (Slot B) of `<db>-head.cdb`. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Superblock {
    pub db_uuid: [u8; 16],
    pub generation: u64,
    pub max_segment_size: u64,
    pub next_inode_id: u64,
    pub segment_count: u32,
    pub wal_head: PhysExtent,
    pub checkpoint_total_len: u64,
    pub checkpoint_crc32c: u32,
    pub checkpoint_extents: Vec<PhysExtent>,
}

impl Superblock {
    /**
     * Encode this superblock into a 4096-byte page with a trailing CRC32C checksum.
     *
     * # Errors
     *
     * `INTERNAL_ERROR` when the checkpoint requires more extents than fit in one superblock.
     */
    pub fn encode(&self) -> Result<[u8; HEADER_SIZE as usize]> {
        if self.checkpoint_extents.len() > MAX_CHECKPOINT_EXTENTS {
            return Err(Error::internal(format!(
                "checkpoint requires {} extents, exceeding superblock limit {MAX_CHECKPOINT_EXTENTS}",
                self.checkpoint_extents.len()
            )));
        }
        let mut page = [0u8; HEADER_SIZE as usize];
        let mut pos = 0;
        write_bytes(&mut page, &mut pos, SUPERBLOCK_MAGIC);
        write_u32(&mut page, &mut pos, FORMAT_VERSION);
        write_bytes(&mut page, &mut pos, &self.db_uuid);
        write_u64(&mut page, &mut pos, self.generation);
        write_u64(&mut page, &mut pos, self.max_segment_size);
        write_u64(&mut page, &mut pos, self.next_inode_id);
        write_u32(&mut page, &mut pos, self.segment_count);
        write_u32(&mut page, &mut pos, self.wal_head.segment_id);
        write_u64(&mut page, &mut pos, self.wal_head.phys_offset);
        write_u64(&mut page, &mut pos, self.wal_head.len);
        write_u64(&mut page, &mut pos, self.checkpoint_total_len);
        write_u32(&mut page, &mut pos, self.checkpoint_crc32c);
        write_u32(&mut page, &mut pos, self.checkpoint_extents.len() as u32);
        for extent in &self.checkpoint_extents {
            write_u32(&mut page, &mut pos, extent.segment_id);
            write_u64(&mut page, &mut pos, extent.phys_offset);
            write_u64(&mut page, &mut pos, extent.len);
        }
        let checksum = crc32c::crc32c(&page[..HEADER_SIZE as usize - 4]);
        page[HEADER_SIZE as usize - 4..].copy_from_slice(&checksum.to_le_bytes());
        Ok(page)
    }

    /**
     * Decode and validate one 4096-byte superblock page.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when the magic, version, extent count, or CRC32C is invalid.
     */
    pub fn decode(page: &[u8; HEADER_SIZE as usize]) -> Result<Self> {
        let expected = u32::from_le_bytes(
            page[HEADER_SIZE as usize - 4..]
                .try_into()
                .expect("4-byte checksum slice"),
        );
        let actual = crc32c::crc32c(&page[..HEADER_SIZE as usize - 4]);
        if actual != expected {
            return Err(Error::format("database superblock checksum mismatch"));
        }
        let mut cursor = Cursor::new(page);
        let magic = cursor.read_fixed::<8>()?;
        if &magic != SUPERBLOCK_MAGIC {
            return Err(Error::format("not a CoordinatorDB database file"));
        }
        let version = cursor.read_u32()?;
        if version != FORMAT_VERSION {
            return Err(Error::format(format!(
                "unsupported database container version {version}"
            )));
        }
        let db_uuid = cursor.read_fixed::<16>()?;
        let generation = cursor.read_u64()?;
        let max_segment_size = cursor.read_u64()?;
        let next_inode_id = cursor.read_u64()?;
        let segment_count = cursor.read_u32()?;
        let wal_head = PhysExtent {
            segment_id: cursor.read_u32()?,
            phys_offset: cursor.read_u64()?,
            len: cursor.read_u64()?,
        };
        let checkpoint_total_len = cursor.read_u64()?;
        let checkpoint_crc32c = cursor.read_u32()?;
        let extent_count = cursor.read_u32()? as usize;
        if extent_count > MAX_CHECKPOINT_EXTENTS {
            return Err(Error::format(
                "database superblock extent count out of range",
            ));
        }
        let mut checkpoint_extents = Vec::with_capacity(extent_count);
        for _ in 0..extent_count {
            checkpoint_extents.push(PhysExtent {
                segment_id: cursor.read_u32()?,
                phys_offset: cursor.read_u64()?,
                len: cursor.read_u64()?,
            });
        }
        Ok(Self {
            db_uuid,
            generation,
            max_segment_size,
            next_inode_id,
            segment_count,
            wal_head,
            checkpoint_total_len,
            checkpoint_crc32c,
            checkpoint_extents,
        })
    }
}

/** 4096-byte header stored at offset 0 of every `<db>-data-N.cdb` segment (`segment_id >= 1`). */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentHeader {
    pub db_uuid: [u8; 16],
    pub segment_id: u32,
}

impl SegmentHeader {
    /** Encode this segment header into a 4096-byte page with a trailing CRC32C. */
    pub fn encode(&self) -> [u8; HEADER_SIZE as usize] {
        let mut page = [0u8; HEADER_SIZE as usize];
        let mut pos = 0;
        write_bytes(&mut page, &mut pos, SEGMENT_MAGIC);
        write_u32(&mut page, &mut pos, FORMAT_VERSION);
        write_bytes(&mut page, &mut pos, &self.db_uuid);
        write_u32(&mut page, &mut pos, self.segment_id);
        let checksum = crc32c::crc32c(&page[..HEADER_SIZE as usize - 4]);
        page[HEADER_SIZE as usize - 4..].copy_from_slice(&checksum.to_le_bytes());
        page
    }

    /**
     * Decode and validate a 4096-byte overflow segment header.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when the magic, version, or checksum is invalid.
     */
    pub fn decode(page: &[u8; HEADER_SIZE as usize]) -> Result<Self> {
        let expected = u32::from_le_bytes(
            page[HEADER_SIZE as usize - 4..]
                .try_into()
                .expect("4-byte checksum slice"),
        );
        let actual = crc32c::crc32c(&page[..HEADER_SIZE as usize - 4]);
        if actual != expected {
            return Err(Error::format("database segment header checksum mismatch"));
        }
        let mut cursor = Cursor::new(page);
        let magic = cursor.read_fixed::<8>()?;
        if &magic != SEGMENT_MAGIC {
            return Err(Error::format("not a CoordinatorDB segment file"));
        }
        let version = cursor.read_u32()?;
        if version != FORMAT_VERSION {
            return Err(Error::format(format!(
                "unsupported database segment version {version}"
            )));
        }
        let db_uuid = cursor.read_fixed::<16>()?;
        let segment_id = cursor.read_u32()?;
        Ok(Self {
            db_uuid,
            segment_id,
        })
    }
}

/** One serialized inode inside a checkpoint snapshot. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointInode {
    pub id: u64,
    pub len: u64,
    /** Whether this inode's extents live in `<db>-data-N.cdb` (`true`) or `<db>-head.cdb` (`false`). */
    pub is_data: bool,
    pub extents: Vec<FileExtent>,
}

/** Full serialized directory and inode snapshot written on checkpoint compaction. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointImage {
    pub next_inode_id: u64,
    pub segment_count: u32,
    pub root_exists: bool,
    pub dirs: Vec<String>,
    pub files: Vec<(String, u64)>,
    pub inodes: Vec<CheckpointInode>,
}

impl CheckpointImage {
    /** Serialize this checkpoint image into bytes and return `(bytes, crc32c)`. */
    pub fn encode(&self) -> (Vec<u8>, u32) {
        let mut out = Vec::with_capacity(4096);
        out.extend_from_slice(CHECKPOINT_MAGIC);
        put_u32(&mut out, FORMAT_VERSION);
        put_u64(&mut out, self.next_inode_id);
        put_u32(&mut out, self.segment_count);
        out.push(u8::from(self.root_exists));
        put_u32(&mut out, self.dirs.len() as u32);
        for dir in &self.dirs {
            put_str(&mut out, dir);
        }
        put_u32(&mut out, self.files.len() as u32);
        for (path, inode_id) in &self.files {
            put_str(&mut out, path);
            put_u64(&mut out, *inode_id);
        }
        put_u32(&mut out, self.inodes.len() as u32);
        for inode in &self.inodes {
            put_u64(&mut out, inode.id);
            put_u64(&mut out, inode.len);
            out.push(u8::from(inode.is_data));
            put_u32(&mut out, inode.extents.len() as u32);
            for ext in &inode.extents {
                put_u64(&mut out, ext.logical_offset);
                put_u32(&mut out, ext.segment_id);
                put_u64(&mut out, ext.phys_offset);
                put_u64(&mut out, ext.len);
            }
        }
        let crc = crc32c::crc32c(&out);
        (out, crc)
    }

    /**
     * Decode and validate a checkpoint payload against `expected_crc`.
     *
     * # Errors
     *
     * `FORMAT_ERROR` when the checksum, magic, version, or framing is corrupt.
     */
    pub fn decode(bytes: &[u8], expected_crc: u32) -> Result<Self> {
        if crc32c::crc32c(bytes) != expected_crc {
            return Err(Error::format("database checkpoint checksum mismatch"));
        }
        let mut cursor = Cursor::new(bytes);
        let magic = cursor.read_fixed::<8>()?;
        if &magic != CHECKPOINT_MAGIC {
            return Err(Error::format("invalid database checkpoint magic"));
        }
        let version = cursor.read_u32()?;
        if version != FORMAT_VERSION {
            return Err(Error::format(format!(
                "unsupported checkpoint version {version}"
            )));
        }
        let next_inode_id = cursor.read_u64()?;
        let segment_count = cursor.read_u32()?;
        let root_exists = cursor.read_u8()? != 0;
        let dir_count = cursor.read_u32()? as usize;
        let mut dirs = Vec::with_capacity(dir_count.min(cursor.remaining() / 4));
        for _ in 0..dir_count {
            dirs.push(cursor.read_str()?);
        }
        let file_count = cursor.read_u32()? as usize;
        let mut files = Vec::with_capacity(file_count.min(cursor.remaining() / 12));
        for _ in 0..file_count {
            let path = cursor.read_str()?;
            let inode_id = cursor.read_u64()?;
            files.push((path, inode_id));
        }
        let inode_count = cursor.read_u32()? as usize;
        let mut inodes = Vec::with_capacity(inode_count.min(cursor.remaining() / 21));
        for _ in 0..inode_count {
            let id = cursor.read_u64()?;
            let len = cursor.read_u64()?;
            let is_data = cursor.read_u8()? != 0;
            let ext_count = cursor.read_u32()? as usize;
            let mut extents = Vec::with_capacity(ext_count.min(cursor.remaining() / 28));
            for _ in 0..ext_count {
                extents.push(FileExtent {
                    logical_offset: cursor.read_u64()?,
                    segment_id: cursor.read_u32()?,
                    phys_offset: cursor.read_u64()?,
                    len: cursor.read_u64()?,
                });
            }
            inodes.push(CheckpointInode {
                id,
                len,
                is_data,
                extents,
            });
        }
        if !cursor.is_empty() {
            return Err(Error::format("trailing bytes in database checkpoint"));
        }
        Ok(Self {
            next_inode_id,
            segment_count,
            root_exists,
            dirs,
            files,
            inodes,
        })
    }
}

/** One logical metadata mutation stored in the embedded container WAL. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalOp {
    CreateDir {
        path: String,
    },
    CreateFile {
        path: String,
        inode_id: u64,
        is_data: bool,
    },
    SetFileData {
        inode_id: u64,
        len: u64,
        extents: Vec<FileExtent>,
    },
    RemoveFile {
        path: String,
    },
    RemoveDir {
        path: String,
    },
    Rename {
        from: String,
        to: String,
    },
    RenameNew {
        from: String,
        to: String,
    },
    HardLink {
        from: String,
        to: String,
    },
    RenameDir {
        from: String,
        to: String,
    },
    /** Advance WAL reading to a newly allocated WAL extent. */
    ChainNext {
        next: PhysExtent,
    },
}

/**
 * Append one framed, CRC32C-protected WAL record to `out`.
 * Stamping `generation` prevents recycled bytes from an earlier generation from being
 * mistaken for valid records on crash recovery.
 */
pub fn encode_wal_record(generation: u64, seq: u64, op: &WalOp, out: &mut Vec<u8>) {
    let mut payload = Vec::with_capacity(64);
    match op {
        WalOp::CreateDir { path } => {
            payload.push(1);
            put_str(&mut payload, path);
        }
        WalOp::CreateFile {
            path,
            inode_id,
            is_data,
        } => {
            payload.push(2);
            put_str(&mut payload, path);
            put_u64(&mut payload, *inode_id);
            payload.push(u8::from(*is_data));
        }
        WalOp::SetFileData {
            inode_id,
            len,
            extents,
        } => {
            payload.push(3);
            put_u64(&mut payload, *inode_id);
            put_u64(&mut payload, *len);
            put_u32(&mut payload, extents.len() as u32);
            for ext in extents {
                put_u64(&mut payload, ext.logical_offset);
                put_u32(&mut payload, ext.segment_id);
                put_u64(&mut payload, ext.phys_offset);
                put_u64(&mut payload, ext.len);
            }
        }
        WalOp::RemoveFile { path } => {
            payload.push(4);
            put_str(&mut payload, path);
        }
        WalOp::RemoveDir { path } => {
            payload.push(5);
            put_str(&mut payload, path);
        }
        WalOp::Rename { from, to } => {
            payload.push(6);
            put_str(&mut payload, from);
            put_str(&mut payload, to);
        }
        WalOp::RenameNew { from, to } => {
            payload.push(7);
            put_str(&mut payload, from);
            put_str(&mut payload, to);
        }
        WalOp::HardLink { from, to } => {
            payload.push(8);
            put_str(&mut payload, from);
            put_str(&mut payload, to);
        }
        WalOp::RenameDir { from, to } => {
            payload.push(9);
            put_str(&mut payload, from);
            put_str(&mut payload, to);
        }
        WalOp::ChainNext { next } => {
            payload.push(10);
            put_u32(&mut payload, next.segment_id);
            put_u64(&mut payload, next.phys_offset);
            put_u64(&mut payload, next.len);
        }
    }
    let start = out.len();
    put_u32(out, WAL_RECORD_MAGIC);
    put_u32(out, payload.len() as u32);
    put_u64(out, generation);
    put_u64(out, seq);
    out.extend_from_slice(&payload);
    let crc = crc32c::crc32c(&out[start..]);
    put_u32(out, crc);
}

/**
 * Try to decode the next WAL record from `bytes` matching `expected_generation` and
 * `expected_seq`. Returns `Ok(None)` cleanly at the end of valid records (including a
 * torn tail left by a crash or stale bytes from a previous generation).
 */
pub fn decode_wal_record(
    bytes: &[u8],
    expected_generation: u64,
    expected_seq: u64,
) -> Option<(WalOp, usize)> {
    if bytes.len() < WAL_HEADER_SIZE + WAL_TRAILER_SIZE {
        return None;
    }
    let magic = u32::from_le_bytes(bytes[0..4].try_into().ok()?);
    if magic != WAL_RECORD_MAGIC {
        return None;
    }
    let payload_len = u32::from_le_bytes(bytes[4..8].try_into().ok()?) as usize;
    let total_len = WAL_HEADER_SIZE
        .checked_add(payload_len)?
        .checked_add(WAL_TRAILER_SIZE)?;
    if total_len > bytes.len() {
        return None;
    }
    let generation = u64::from_le_bytes(bytes[8..16].try_into().ok()?);
    let seq = u64::from_le_bytes(bytes[16..24].try_into().ok()?);
    if generation != expected_generation || seq != expected_seq {
        return None;
    }
    let expected_crc = u32::from_le_bytes(
        bytes[total_len - WAL_TRAILER_SIZE..total_len]
            .try_into()
            .ok()?,
    );
    let actual_crc = crc32c::crc32c(&bytes[..total_len - WAL_TRAILER_SIZE]);
    if actual_crc != expected_crc {
        return None;
    }
    let mut cursor = Cursor::new(&bytes[WAL_HEADER_SIZE..WAL_HEADER_SIZE + payload_len]);
    let op = decode_wal_op(&mut cursor).ok()?;
    if !cursor.is_empty() {
        return None;
    }
    Some((op, total_len))
}

fn decode_wal_op(cursor: &mut Cursor<'_>) -> Result<WalOp> {
    let tag = cursor.read_u8()?;
    match tag {
        1 => Ok(WalOp::CreateDir {
            path: cursor.read_str()?,
        }),
        2 => Ok(WalOp::CreateFile {
            path: cursor.read_str()?,
            inode_id: cursor.read_u64()?,
            is_data: cursor.read_u8()? != 0,
        }),
        3 => {
            let inode_id = cursor.read_u64()?;
            let len = cursor.read_u64()?;
            let count = cursor.read_u32()? as usize;
            let mut extents = Vec::with_capacity(count.min(cursor.remaining() / 28));
            for _ in 0..count {
                extents.push(FileExtent {
                    logical_offset: cursor.read_u64()?,
                    segment_id: cursor.read_u32()?,
                    phys_offset: cursor.read_u64()?,
                    len: cursor.read_u64()?,
                });
            }
            Ok(WalOp::SetFileData {
                inode_id,
                len,
                extents,
            })
        }
        4 => Ok(WalOp::RemoveFile {
            path: cursor.read_str()?,
        }),
        5 => Ok(WalOp::RemoveDir {
            path: cursor.read_str()?,
        }),
        6 => Ok(WalOp::Rename {
            from: cursor.read_str()?,
            to: cursor.read_str()?,
        }),
        7 => Ok(WalOp::RenameNew {
            from: cursor.read_str()?,
            to: cursor.read_str()?,
        }),
        8 => Ok(WalOp::HardLink {
            from: cursor.read_str()?,
            to: cursor.read_str()?,
        }),
        9 => Ok(WalOp::RenameDir {
            from: cursor.read_str()?,
            to: cursor.read_str()?,
        }),
        10 => Ok(WalOp::ChainNext {
            next: PhysExtent {
                segment_id: cursor.read_u32()?,
                phys_offset: cursor.read_u64()?,
                len: cursor.read_u64()?,
            },
        }),
        other => Err(Error::new(
            ErrorCode::FormatError,
            format!("unknown container WAL tag {other}"),
        )),
    }
}

fn write_bytes(dst: &mut [u8], pos: &mut usize, src: &[u8]) {
    dst[*pos..*pos + src.len()].copy_from_slice(src);
    *pos += src.len();
}

fn write_u32(dst: &mut [u8], pos: &mut usize, value: u32) {
    write_bytes(dst, pos, &value.to_le_bytes());
}

fn write_u64(dst: &mut [u8], pos: &mut usize, value: u64) {
    write_bytes(dst, pos, &value.to_le_bytes());
}

fn put_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_le_bytes());
}

fn put_str(out: &mut Vec<u8>, value: &str) {
    put_u32(out, value.len() as u32);
    out.extend_from_slice(value.as_bytes());
}

struct Cursor<'a> {
    bytes: &'a [u8],
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes }
    }

    fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    fn remaining(&self) -> usize {
        self.bytes.len()
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.bytes.len() < n {
            return Err(Error::format("unexpected end of container metadata"));
        }
        let (head, tail) = self.bytes.split_at(n);
        self.bytes = tail;
        Ok(head)
    }

    fn read_fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into().expect("fixed length slice"))
    }

    fn read_u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn read_u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.read_fixed::<4>()?))
    }

    fn read_u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.read_fixed::<8>()?))
    }

    fn read_str(&mut self) -> Result<String> {
        let len = self.read_u32()? as usize;
        let bytes = self.take(len)?;
        std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|_| Error::format("container metadata path is not valid UTF-8"))
    }
}
