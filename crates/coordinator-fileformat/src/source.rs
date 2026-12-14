/*! Source capabilities and bounded, statement-owned random-access spooling. */

use std::fs::create_dir_all;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use coordinator_types::{Error, ErrorCode, Result};
use tempfile::{Builder, NamedTempFile};

/** A source that supports both sequential reads and repositioning. */
pub trait ReadSeek: Read + Seek + Send + Sync {}
impl<T: Read + Seek + Send + Sync> ReadSeek for T {}

/** The capability supplied by one opened input source. */
pub enum InputAccess {
    Sequential(Box<dyn Read + Send>),
    RandomAccess(Box<dyn ReadSeek>),
}

impl InputAccess {
    /** Take the sequential reader or reject a source that needs a block-level adapter. */
    pub fn into_sequential(self) -> Result<Box<dyn Read + Send>> {
        match self {
            Self::Sequential(reader) => Ok(reader),
            Self::RandomAccess(_) => Err(Error::new(
                ErrorCode::UnsupportedFeature,
                "Random-access input requires a block decoder rather than a row stream",
            )),
        }
    }
}

/**
 * One bounded temporary input file. Its owner keeps it alive while a random-access
 * decoder is open; every other exit, including errors and cancellation, removes it.
 */
#[derive(Debug)]
pub struct InputSpool {
    file: NamedTempFile,
    written: u64,
    limit: u64,
}

impl InputSpool {
    /** Create a private spool below `root`, creating only its parent directory. */
    pub fn new(root: &Path, limit: u64) -> Result<Self> {
        create_dir_all(root)?;
        let file = Builder::new().prefix(".input-spool-").tempfile_in(root)?;
        Ok(Self {
            file,
            written: 0,
            limit,
        })
    }

    /** The on-disk path, useful for cleanup checks and diagnostics. */
    pub fn path(&self) -> PathBuf {
        self.file.path().to_path_buf()
    }

    /**
     * Append bytes if the complete spool stays within its configured limit.
     * No bytes are accepted when `max_input_temp_file_bytes` is zero.
     */
    pub fn write_all(&mut self, bytes: &[u8]) -> Result<()> {
        let next = u64::try_from(bytes.len())
            .ok()
            .and_then(|length| self.written.checked_add(length))
            .ok_or_else(spool_limit_error)?;
        if next > self.limit {
            return Err(spool_limit_error());
        }
        self.file.write_all(bytes)?;
        self.written = next;
        Ok(())
    }

    /** Flush and rewind the spool, transferring its cleanup ownership to the reader. */
    pub fn finish(mut self) -> Result<InputAccess> {
        self.file.flush()?;
        self.file.seek(SeekFrom::Start(0))?;
        Ok(InputAccess::RandomAccess(Box::new(self.file)))
    }
}

fn spool_limit_error() -> Error {
    Error::new(
        ErrorCode::SqlLimitExceeded,
        "Formatted input exceeds max_input_temp_file_bytes",
    )
}

/**
 * Copy a sequential source into a bounded spool without retaining the source in memory.
 * `check_cancelled` runs before every read and preserves its original error code.
 */
pub fn spool(
    reader: &mut dyn Read,
    root: &Path,
    limit: u64,
    mut check_cancelled: impl FnMut() -> Result<()>,
) -> Result<InputSpool> {
    let mut spool = InputSpool::new(root, limit)?;
    let mut buffer = [0; 64 * 1024];
    loop {
        check_cancelled()?;
        let read = reader.read(&mut buffer)?;
        if read == 0 {
            return Ok(spool);
        }
        spool.write_all(&buffer[..read])?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn a_finished_spool_reads_from_the_start_and_cleans_up_on_drop() {
        let root = tempfile::tempdir().unwrap();
        let mut source = Cursor::new(vec![7; 100_000]);
        let spool = spool(&mut source, root.path(), 100_000, || Ok(())).unwrap();
        let path = spool.path();
        assert!(path.exists());
        let mut access = spool.finish().unwrap();
        let InputAccess::RandomAccess(reader) = &mut access else {
            panic!("spooled input must be seekable")
        };
        let mut decoded = Vec::new();
        reader.read_to_end(&mut decoded).unwrap();
        assert_eq!(decoded, vec![7; 100_000]);
        reader.seek(SeekFrom::Start(1)).unwrap();
        let mut first = [0];
        reader.read_exact(&mut first).unwrap();
        assert_eq!(first, [7]);
        drop(access);
        assert!(!path.exists());
    }

    #[test]
    fn limit_errors_remove_the_partial_spool() {
        let root = tempfile::tempdir().unwrap();
        let mut spool = InputSpool::new(root.path(), 3).unwrap();
        let path = spool.path();
        let error = spool.write_all(b"four").unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::SqlLimitExceeded);
        drop(spool);
        assert!(!path.exists());
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
    }

    #[test]
    fn zero_allows_only_an_empty_source() {
        let root = tempfile::tempdir().unwrap();
        assert!(spool(&mut Cursor::new([]), root.path(), 0, || Ok(())).is_ok());
        let error = spool(&mut Cursor::new([1]), root.path(), 0, || Ok(())).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::SqlLimitExceeded);
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
    }

    #[test]
    fn cancellation_preserves_its_code_and_cleans_up() {
        let root = tempfile::tempdir().unwrap();
        let error = spool(&mut Cursor::new([1, 2, 3]), root.path(), 10, || {
            Err(Error::new(ErrorCode::QueryWasCancelled, "cancelled"))
        })
        .unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::QueryWasCancelled);
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
    }

    #[test]
    fn source_errors_preserve_their_code_and_clean_up() {
        struct Broken;
        impl Read for Broken {
            fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
                Err(std::io::Error::other("broken"))
            }
        }
        let root = tempfile::tempdir().unwrap();
        let error = spool(&mut Broken, root.path(), 10, || Ok(())).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::IoError);
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
    }

    #[test]
    fn a_directory_creation_failure_is_an_io_error() {
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("not-a-directory");
        std::fs::write(&file, b"x").unwrap();
        let error = InputSpool::new(&file, 1).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::IoError);
    }
}
