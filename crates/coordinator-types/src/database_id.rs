/*! UUID identities and the database information shared by catalog readers. */

use std::io::Read;

use crate::{Error, ErrorCode, Result};

/** A stable, path-safe Playground namespace shared by HTTP and SQL authorization. */
pub fn playground_user_directory(user: &str) -> String {
    let mut encoded = String::with_capacity(user.len() * 2);
    for byte in user.as_bytes() {
        use std::fmt::Write as _;
        let _ = write!(encoded, "{byte:02x}");
    }
    encoded
}

/**
 * Deterministic per-database scratch directory inside the OS temporary directory.
 * Keeps ephemeral spill files and Playground runtime state out of the database directory.
 */
pub fn database_temp_dir(database: &std::path::Path, kind: &str) -> std::path::PathBuf {
    let canonical = std::fs::canonicalize(database).unwrap_or_else(|_| database.to_path_buf());
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in canonical.as_os_str().as_encoded_bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    std::env::temp_dir().join(format!("coordinatordb-{kind}-{hash:016x}"))
}

/** A database identity, independent of its name and of any connection's current database. */
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DatabaseId(pub u128);

impl DatabaseId {
    /** The built-in default database. */
    pub const DEFAULT: Self = Self(1);
    /** The built-in system database. */
    pub const SYSTEM: Self = Self(2);
    /** The connection's temporary objects, never persisted. */
    pub const TEMPORARY: Self = Self(0);
}

/** The metadata of a database visible to one statement. */
#[derive(Clone, Debug)]
pub struct DatabaseInfo {
    /** Stable database identity. */
    pub id: DatabaseId,
    /** The database's UUID. */
    pub uuid: u128,
    /** Its current SQL name. */
    pub name: String,
    /** The database's metadata file. */
    pub metadata_path: String,
    /** The data directory root. */
    pub data_path: String,
    /** Whether the database represents session-local temporary objects. */
    pub temporary: bool,
}

/**
 * Generate a version-4 UUID from the operating system's random source.
 *
 * # Errors
 *
 * `IO_ERROR` when the operating system cannot supply random bytes.
 */
pub fn new_uuid() -> Result<u128> {
    let mut bytes = [0; 16];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut file| file.read_exact(&mut bytes))
        .map_err(|error| {
            Error::new(ErrorCode::IoError, format!("Cannot generate UUID: {error}"))
        })?;
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Ok(u128::from_be_bytes(bytes))
}

/** The canonical UUID spelling used by metadata and data directories. */
pub fn uuid_text(uuid: u128) -> String {
    let text = format!("{uuid:032x}");
    format!(
        "{}-{}-{}-{}-{}",
        &text[..8],
        &text[8..12],
        &text[12..16],
        &text[16..20],
        &text[20..]
    )
}

/**
 * Read a canonical UUID.
 *
 * # Errors
 *
 * `FORMAT_ERROR` when the text is not a UUID.
 */
pub fn parse_uuid(text: &str) -> Result<u128> {
    let compact: String = text.chars().filter(|&c| c != '-').collect();
    if compact.len() != 32 {
        return Err(Error::format("Invalid UUID"));
    }
    u128::from_str_radix(&compact, 16).map_err(|_| Error::format("Invalid UUID"))
}

/** The directory of a UUID-identified table under the server's data root. */
pub fn table_data_path(uuid: u128) -> String {
    let text = uuid_text(uuid);
    format!("store/{}/{text}", &text[..3])
}
