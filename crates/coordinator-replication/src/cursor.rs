/*!
 * Shard replication cursors, live replication states, and binary-encoded replication entries.
 */

use coordinator_types::{Error, ErrorCode, Result};

/** Wire-encoded lifecycle state of a replication participant or peer stream. */
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum ReplicationState {
    #[default]
    Standalone = 0,
    Primary = 1,
    Connecting = 2,
    Bootstrapping = 3,
    Streaming = 4,
    Paused = 5,
    Fenced = 6,
    Error = 7,
}

impl ReplicationState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Standalone => "standalone",
            Self::Primary => "primary",
            Self::Connecting => "connecting",
            Self::Bootstrapping => "bootstrapping",
            Self::Streaming => "streaming",
            Self::Paused => "paused",
            Self::Fenced => "fenced",
            Self::Error => "error",
        }
    }

    pub fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::Standalone,
            1 => Self::Primary,
            2 => Self::Connecting,
            3 => Self::Bootstrapping,
            4 => Self::Streaming,
            5 => Self::Paused,
            6 => Self::Fenced,
            7 => Self::Error,
            _ => Self::Error,
        }
    }

    pub fn to_u8(self) -> u8 {
        self as u8
    }
}

/** Monotonic position within one shard's replication stream. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationCursor {
    pub shard_id: String,
    pub epoch: u64,
    pub lsn: u64,
}

/** Identity of one published `ColumnStore` part referenced by a replication entry. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartRef {
    pub partition_id: String,
    pub name: String,
    pub min_block: u64,
    pub max_block: u64,
    pub level: u64,
    pub mutation: u64,
}

/** One atomic committed shard operation stored in the primary's replication log. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplicationEntry {
    /**
     * Canonical user DDL (`CREATE DATABASE/TABLE/VIEW/DICTIONARY/FUNCTION/INDEX`, `ALTER`,
     * `RENAME`, `DROP`, etc.) with deterministic `UUID '...'` where applicable.
     */
    Ddl { db: String, sql: String },

    /**
     * One or more newly published `ColumnStore` parts (from `INSERT`, `UPDATE`/`DELETE`
     * mutation rewrite, or `MERGE`). The actual compressed files are read from `FileStore`
     * when streaming to replicas (or coalesced to a covering active part if already merged).
     */
    ColumnStoreParts {
        db: String,
        table_id: u128,
        parts: Vec<PartRef>,
        /** Optional block range `[min_block, max_block]` replaced by these parts. */
        replace_range: Option<(u64, u64)>,
    },

    /** Truncate all active parts of one `ColumnStore` table. */
    ColumnStoreTruncate { db: String, table_id: u128 },

    /** Drop/detach all active parts of one `ColumnStore` partition. */
    ColumnStoreDropPartition {
        db: String,
        table_id: u128,
        partition_id: String,
    },

    /** One committed delta frame of a single `MemoryStore` table (`format::encode_frame` payload). */
    MemoryStoreFrame {
        db: String,
        table_id: u128,
        sequence: u64,
        frame_bytes: Vec<u8>,
    },

    /** Atomic multi-table `MemoryStore` constraint-group commit (UNIQUE / FOREIGN KEY cascades). */
    MemoryStoreGroup {
        db: String,
        frames: Vec<(u128, u64, Vec<u8>)>,
    },

    /** Durable sequence advance (`nextval` cache block, `setval`, or `ALTER SEQUENCE ... RESTART`). */
    SequenceAdvance {
        db: String,
        sequence_id: u128,
        last_value: i128,
        is_called: bool,
    },
}

const TAG_DDL: u8 = 1;
const TAG_COLUMNSTORE_PARTS: u8 = 2;
const TAG_COLUMNSTORE_TRUNCATE: u8 = 3;
const TAG_MEMORYSTORE_FRAME: u8 = 4;
const TAG_MEMORYSTORE_GROUP: u8 = 5;
const TAG_SEQUENCE_ADVANCE: u8 = 6;
const TAG_COLUMNSTORE_DROP_PARTITION: u8 = 7;

impl ReplicationEntry {
    /** Encode `self` into a self-contained binary payload. */
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Self::Ddl { db, sql } => {
                out.push(TAG_DDL);
                put_str(&mut out, db);
                put_str(&mut out, sql);
            }
            Self::ColumnStoreParts {
                db,
                table_id,
                parts,
                replace_range,
            } => {
                out.push(TAG_COLUMNSTORE_PARTS);
                put_str(&mut out, db);
                out.extend_from_slice(&table_id.to_be_bytes());
                out.extend_from_slice(&(parts.len() as u32).to_be_bytes());
                for part in parts {
                    put_str(&mut out, &part.partition_id);
                    put_str(&mut out, &part.name);
                    out.extend_from_slice(&part.min_block.to_be_bytes());
                    out.extend_from_slice(&part.max_block.to_be_bytes());
                    out.extend_from_slice(&part.level.to_be_bytes());
                    out.extend_from_slice(&part.mutation.to_be_bytes());
                }
                match replace_range {
                    Some((min_b, max_b)) => {
                        out.push(1);
                        out.extend_from_slice(&min_b.to_be_bytes());
                        out.extend_from_slice(&max_b.to_be_bytes());
                    }
                    None => out.push(0),
                }
            }
            Self::ColumnStoreTruncate { db, table_id } => {
                out.push(TAG_COLUMNSTORE_TRUNCATE);
                put_str(&mut out, db);
                out.extend_from_slice(&table_id.to_be_bytes());
            }
            Self::ColumnStoreDropPartition {
                db,
                table_id,
                partition_id,
            } => {
                out.push(TAG_COLUMNSTORE_DROP_PARTITION);
                put_str(&mut out, db);
                out.extend_from_slice(&table_id.to_be_bytes());
                put_str(&mut out, partition_id);
            }
            Self::MemoryStoreFrame {
                db,
                table_id,
                sequence,
                frame_bytes,
            } => {
                out.push(TAG_MEMORYSTORE_FRAME);
                put_str(&mut out, db);
                out.extend_from_slice(&table_id.to_be_bytes());
                out.extend_from_slice(&sequence.to_be_bytes());
                put_bytes(&mut out, frame_bytes);
            }
            Self::MemoryStoreGroup { db, frames } => {
                out.push(TAG_MEMORYSTORE_GROUP);
                put_str(&mut out, db);
                out.extend_from_slice(&(frames.len() as u32).to_be_bytes());
                for (table_id, sequence, frame_bytes) in frames {
                    out.extend_from_slice(&table_id.to_be_bytes());
                    out.extend_from_slice(&sequence.to_be_bytes());
                    put_bytes(&mut out, frame_bytes);
                }
            }
            Self::SequenceAdvance {
                db,
                sequence_id,
                last_value,
                is_called,
            } => {
                out.push(TAG_SEQUENCE_ADVANCE);
                put_str(&mut out, db);
                out.extend_from_slice(&sequence_id.to_be_bytes());
                out.extend_from_slice(&last_value.to_be_bytes());
                out.push(u8::from(*is_called));
            }
        }
        out
    }

    /** Decode a binary payload produced by [`encode`](Self::encode). */
    pub fn decode(mut input: &[u8]) -> Result<Self> {
        let tag = take_u8(&mut input)?;
        let entry = match tag {
            TAG_DDL => {
                let db = take_str(&mut input)?;
                let sql = take_str(&mut input)?;
                Self::Ddl { db, sql }
            }
            TAG_COLUMNSTORE_PARTS => {
                let db = take_str(&mut input)?;
                let table_id = take_u128(&mut input)?;
                let count = take_u32(&mut input)? as usize;
                let mut parts = Vec::with_capacity(count.min(1024));
                for _ in 0..count {
                    let partition_id = take_str(&mut input)?;
                    let name = take_str(&mut input)?;
                    let min_block = take_u64(&mut input)?;
                    let max_block = take_u64(&mut input)?;
                    let level = take_u64(&mut input)?;
                    let mutation = take_u64(&mut input)?;
                    parts.push(PartRef {
                        partition_id,
                        name,
                        min_block,
                        max_block,
                        level,
                        mutation,
                    });
                }
                let has_range = take_u8(&mut input)?;
                let replace_range = if has_range != 0 {
                    let min_b = take_u64(&mut input)?;
                    let max_b = take_u64(&mut input)?;
                    Some((min_b, max_b))
                } else {
                    None
                };
                Self::ColumnStoreParts {
                    db,
                    table_id,
                    parts,
                    replace_range,
                }
            }
            TAG_COLUMNSTORE_TRUNCATE => {
                let db = take_str(&mut input)?;
                let table_id = take_u128(&mut input)?;
                Self::ColumnStoreTruncate { db, table_id }
            }
            TAG_COLUMNSTORE_DROP_PARTITION => {
                let db = take_str(&mut input)?;
                let table_id = take_u128(&mut input)?;
                let partition_id = take_str(&mut input)?;
                Self::ColumnStoreDropPartition {
                    db,
                    table_id,
                    partition_id,
                }
            }
            TAG_MEMORYSTORE_FRAME => {
                let db = take_str(&mut input)?;
                let table_id = take_u128(&mut input)?;
                let sequence = take_u64(&mut input)?;
                let frame_bytes = take_bytes(&mut input)?;
                Self::MemoryStoreFrame {
                    db,
                    table_id,
                    sequence,
                    frame_bytes,
                }
            }
            TAG_MEMORYSTORE_GROUP => {
                let db = take_str(&mut input)?;
                let count = take_u32(&mut input)? as usize;
                let mut frames = Vec::with_capacity(count.min(256));
                for _ in 0..count {
                    let table_id = take_u128(&mut input)?;
                    let sequence = take_u64(&mut input)?;
                    let frame_bytes = take_bytes(&mut input)?;
                    frames.push((table_id, sequence, frame_bytes));
                }
                Self::MemoryStoreGroup { db, frames }
            }
            TAG_SEQUENCE_ADVANCE => {
                let db = take_str(&mut input)?;
                let sequence_id = take_u128(&mut input)?;
                let last_value = take_i128(&mut input)?;
                let is_called = take_u8(&mut input)? != 0;
                Self::SequenceAdvance {
                    db,
                    sequence_id,
                    last_value,
                    is_called,
                }
            }
            other => {
                return Err(Error::new(
                    ErrorCode::FormatError,
                    format!("unknown replication entry tag {other}"),
                ));
            }
        };
        if !input.is_empty() {
            return Err(Error::new(
                ErrorCode::FormatError,
                "trailing bytes after replication entry",
            ));
        }
        Ok(entry)
    }
}

fn put_str(out: &mut Vec<u8>, s: &str) {
    put_bytes(out, s.as_bytes());
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(bytes);
}

fn take_exact<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    if input.len() < len {
        return Err(Error::new(
            ErrorCode::FormatError,
            "truncated replication entry payload",
        ));
    }
    let (head, tail) = input.split_at(len);
    *input = tail;
    Ok(head)
}

fn take_u8(input: &mut &[u8]) -> Result<u8> {
    Ok(take_exact(input, 1)?[0])
}

fn take_array<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    let bytes = take_exact(input, N)?;
    bytes.try_into().map_err(|_| {
        Error::new(
            ErrorCode::FormatError,
            "truncated replication entry payload",
        )
    })
}

fn take_u32(input: &mut &[u8]) -> Result<u32> {
    Ok(u32::from_be_bytes(take_array(input)?))
}

fn take_u64(input: &mut &[u8]) -> Result<u64> {
    Ok(u64::from_be_bytes(take_array(input)?))
}

fn take_u128(input: &mut &[u8]) -> Result<u128> {
    Ok(u128::from_be_bytes(take_array(input)?))
}

fn take_i128(input: &mut &[u8]) -> Result<i128> {
    Ok(i128::from_be_bytes(take_array(input)?))
}

fn take_bytes(input: &mut &[u8]) -> Result<Vec<u8>> {
    let len = take_u32(input)? as usize;
    Ok(take_exact(input, len)?.to_vec())
}

fn take_str(input: &mut &[u8]) -> Result<String> {
    let bytes = take_bytes(input)?;
    String::from_utf8(bytes)
        .map_err(|_| Error::new(ErrorCode::FormatError, "replication string is not UTF-8"))
}
