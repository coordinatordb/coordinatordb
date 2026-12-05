/*!
 * The history of the interactive client: the statements and `help` commands of its
 * terminal sessions, recalled with Up and Down and searched with Ctrl+R, also after
 * the client or the server restarts.
 *
 * It is kept in [`FILE_NAME`] in the user's home directory. The format is rustyline's:
 * a `#V2` line,
 * then one entry per line with its line breaks and backslashes escaped (`\n`,
 * `\\`), so a statement typed on several lines is one entry and comes back whole.
 * rustyline creates the file readable and writable by its owner only (mode 0600 on
 * Unix) and writes it under an exclusive lock. When another console wrote to the
 * file since this one last did, the new entries are merged into what is there, so
 * consoles running side by side lose none of each other's entries; each console
 * recalls the entries the file held when it started, then its own.
 *
 * The history keeps the last [`MAX_ENTRIES`] entries, in memory and in the file. A
 * file that cannot be read or written is reported as an error line, and the session
 * goes on with its history in memory only (see [`HistoryFile`]). Piped input and
 * `--query` keep no history.
 *
 * # Examples
 *
 * ```text
 * $ cat ~/cdb-client-history
 * #V2
 * SELECT id, name\n  FROM users
 * help select
 * ```
 */

use crate::CliResult;
use crate::error_line::OneLine;
use coordinator::Error;
use rustyline::error::ReadlineError;
use rustyline::history::{DefaultHistory, History};
use std::io;
use std::path::{Path, PathBuf};

/** The name of the history file in the home directory. */
const FILE_NAME: &str = "cdb-client-history";

/**
 * The number of entries the history keeps, in memory and in the file; the oldest
 * go first. It bounds the memory of a session and the time to load the file when
 * the client starts.
 */
pub const MAX_ENTRIES: usize = 10_000;

/**
 * The history file of one terminal session: its path, or none when the session keeps
 * its history in memory only (there is no home directory, or the file failed).
 *
 * # Examples
 *
 * ```text
 * let mut file = HistoryFile::open(editor.history_mut());
 * editor.history_mut().add_owned("SELECT 1".to_owned())?;
 * file.save(editor.history_mut());   // appends `SELECT 1` to the file
 * ```
 */
pub struct HistoryFile {
    path: Option<PathBuf>,
}

impl HistoryFile {
    /**
     * Find the history file of the user and load its entries into `history`.
     *
     * The file is [`FILE_NAME`] in the home directory: `HOME` on Unix (the password
     * database when it is unset), the profile folder on Windows. A missing file is
     * an empty history; the first [`HistoryFile::save`] creates it.
     *
     * A file that exists but cannot be read (no permission, a directory, text that
     * is not UTF-8) is reported to stderr as an error line, `IO_ERROR` `cannot read
     * history file <path>: ...`, and the session then keeps its history in memory
     * only, so it never overwrites a file it could not read.
     */
    pub fn open(history: &mut DefaultHistory) -> HistoryFile {
        Self::at(home_file(), history)
    }

    /** [`HistoryFile::open`] for the file at `path`; `None` keeps no file. */
    fn at(path: Option<PathBuf>, history: &mut DefaultHistory) -> HistoryFile {
        let path = path.filter(|path| match load(history, path) {
            Ok(()) => true,
            Err(error) => {
                eprintln!("{}", OneLine(&error));
                false
            }
        });
        HistoryFile { path }
    }

    /**
     * Write the entries added to `history` since the last save to the file. Nothing
     * is written when there are none, so calling it after every input line costs no
     * I/O for lines that add no entry.
     *
     * A failed write is reported to stderr as an error line, `IO_ERROR` `cannot
     * write history file <path>: ...`, once: the session then keeps its history in
     * memory only.
     */
    pub fn save(&mut self, history: &mut DefaultHistory) {
        if let Some(path) = &self.path
            && let Err(error) = append(history, path)
        {
            eprintln!("{}", OneLine(&error));
            self.path = None;
        }
    }
}

/**
 * `~/cdb-client-history`: [`FILE_NAME`] in the home directory.
 *
 * # Returns
 *
 * `None` when there is no home directory or `HOME` is empty: a relative path would
 * put the file in whatever directory the client was started from.
 */
fn home_file() -> Option<PathBuf> {
    std::env::home_dir()
        .filter(|home| !home.as_os_str().is_empty())
        .map(|home| home.join(FILE_NAME))
}

/**
 * Load the entries of the file at `path` into `history`, oldest first. When the
 * file holds more entries than the history's limit, the newest ones are kept.
 *
 * # Errors
 *
 * `IO_ERROR` `cannot read history file <path>: ...` - the file exists but cannot be
 * read: no permission, a directory, text that is not UTF-8. A missing file is not
 * an error; `history` stays as it was.
 *
 * # Examples
 *
 * ```text
 * load(&mut history, Path::new("/home/ann/cdb-client-history"))?;
 * ```
 */
fn load(history: &mut DefaultHistory, path: &Path) -> CliResult<()> {
    match history.load(path) {
        Err(ReadlineError::Io(error)) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        loaded => loaded.map_err(|error| {
            Error::report(&error)
                .with_context(format!("cannot read history file {}", path.display()))
        }),
    }
}

/**
 * Append the entries added to `history` since it last loaded or wrote `path` to the
 * file, creating it when it is missing. When the file changed since (another
 * console wrote to it), would exceed the history's limit, or was never loaded by
 * `history`, rustyline rereads it and rewrites it with the newest entries of both.
 * Once the file holds [`MAX_ENTRIES`] entries every append is such a rewrite: about
 * 2.5 ms for a 1 MiB file.
 *
 * # Errors
 *
 * `IO_ERROR` `cannot write history file <path>: ...` - the file or its directory
 * cannot be opened, locked, read back, or written.
 *
 * # Examples
 *
 * ```text
 * history.add_owned("SELECT 1".to_owned())?;
 * append(&mut history, path)?;   // the file ends with the line `SELECT 1`
 * ```
 */
fn append(history: &mut DefaultHistory, path: &Path) -> CliResult<()> {
    history.append(path).map_err(|error| {
        Error::report(&error).with_context(format!("cannot write history file {}", path.display()))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator::ErrorCode;
    use rustyline::Config;
    use std::fs;
    use std::sync::atomic::{AtomicU64, Ordering};

    /**
     * Rustyline briefly changes the process umask while opening its history file. Run
     * each history case in its own process so parallel log/configuration tests cannot
     * create directories without owner execute permission during that interval.
     */
    fn isolated(name: &str) -> bool {
        const CHILD: &str = "COORDINATOR_HISTORY_TEST";
        let name = format!("history::tests::{name}");
        if std::env::var(CHILD).as_deref() == Ok(name.as_str()) {
            return false;
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &name, "--test-threads=1"])
            .env(CHILD, &name)
            .output()
            .unwrap();
        assert!(
            output.status.success()
                && String::from_utf8_lossy(&output.stdout)
                    .contains("test result: ok. 1 passed; 0 failed;"),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        true
    }

    /** A fresh, empty directory under the system temporary directory. */
    fn temp_directory() -> PathBuf {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let directory = std::env::temp_dir().join(format!(
            "coordinator_history_{}_{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&directory);
        fs::create_dir(&directory).unwrap();
        directory
    }

    /** An empty history that keeps `limit` entries, as the client configures it. */
    fn history(limit: usize) -> DefaultHistory {
        let config = Config::builder()
            .max_history_size(limit)
            .unwrap()
            .history_ignore_dups(true)
            .unwrap()
            .build();
        DefaultHistory::with_config(&config)
    }

    /** The entries of `history`, oldest first. */
    fn entries(history: &DefaultHistory) -> Vec<&str> {
        history.iter().map(String::as_str).collect()
    }

    /** The entries of the file at `path`, read into a fresh history. */
    fn file_entries(path: &Path) -> Vec<String> {
        let mut history = history(MAX_ENTRIES);
        load(&mut history, path).unwrap();
        history.iter().cloned().collect()
    }

    #[test]
    fn a_missing_file_is_an_empty_history() {
        if isolated("a_missing_file_is_an_empty_history") {
            return;
        }
        let directory = temp_directory();
        let mut history = history(MAX_ENTRIES);
        load(&mut history, &directory.join(FILE_NAME)).unwrap();
        assert!(history.is_empty());
        // Saving nothing creates no file.
        append(&mut history, &directory.join(FILE_NAME)).unwrap();
        assert!(!directory.join(FILE_NAME).exists());
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn multi_line_entries_come_back_whole() {
        if isolated("multi_line_entries_come_back_whole") {
            return;
        }
        let directory = temp_directory();
        let path = directory.join(FILE_NAME);
        let mut history = history(MAX_ENTRIES);
        history.add("SELECT 1 AS a,\n  2 AS b").unwrap();
        history.add(r"SELECT '\n' AS backslash").unwrap();
        append(&mut history, &path).unwrap();
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            "#V2\nSELECT 1 AS a,\\n  2 AS b\nSELECT '\\\\n' AS backslash\n"
        );
        assert_eq!(
            file_entries(&path),
            ["SELECT 1 AS a,\n  2 AS b", r"SELECT '\n' AS backslash"]
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn the_file_keeps_the_newest_entries() {
        if isolated("the_file_keeps_the_newest_entries") {
            return;
        }
        let directory = temp_directory();
        let path = directory.join(FILE_NAME);
        let mut history = history(3);
        for entry in ["one", "two", "three", "four", "five"] {
            history.add(entry).unwrap();
            append(&mut history, &path).unwrap();
        }
        assert_eq!(entries(&history), ["three", "four", "five"]);
        assert_eq!(file_entries(&path), ["three", "four", "five"]);
        // A history with a smaller limit loads the newest entries of a longer file.
        let mut short = self::history(2);
        load(&mut short, &path).unwrap();
        assert_eq!(entries(&short), ["four", "five"]);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn consoles_side_by_side_keep_each_others_entries() {
        if isolated("consoles_side_by_side_keep_each_others_entries") {
            return;
        }
        let directory = temp_directory();
        let path = directory.join(FILE_NAME);
        fs::write(&path, "#V2\nearlier\n").unwrap();
        let (mut first, mut second) = (history(MAX_ENTRIES), history(MAX_ENTRIES));
        load(&mut first, &path).unwrap();
        load(&mut second, &path).unwrap();
        let add = |history: &mut DefaultHistory, entry: &str| {
            history.add(entry).unwrap();
            append(history, &path).unwrap();
        };
        add(&mut first, "a");
        add(&mut second, "b");
        add(&mut first, "c");
        assert_eq!(file_entries(&path), ["earlier", "a", "b", "c"]);
        // Each console recalls the file as it started, then its own entries.
        assert_eq!(entries(&first), ["earlier", "a", "c"]);
        assert_eq!(entries(&second), ["earlier", "b"]);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn a_file_that_cannot_be_used_is_an_io_error() {
        if isolated("a_file_that_cannot_be_used_is_an_io_error") {
            return;
        }
        // A directory where the file should be cannot be read or written.
        let directory = temp_directory();
        let path = directory.join(FILE_NAME);
        fs::create_dir(&path).unwrap();
        let mut history = history(MAX_ENTRIES);
        let error = load(&mut history, &path).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::IoError);
        assert!(
            error
                .message()
                .starts_with(&format!("cannot read history file {}: ", path.display())),
            "{error}"
        );
        history.add("SELECT 1").unwrap();
        let error = append(&mut history, &path).unwrap_err();
        assert_eq!(error.error_code(), ErrorCode::IoError);
        assert!(
            error
                .message()
                .starts_with(&format!("cannot write history file {}: ", path.display())),
            "{error}"
        );

        // The session goes on in memory only: a failed file is never written.
        let mut history = self::history(MAX_ENTRIES);
        let mut file = HistoryFile::at(Some(path.clone()), &mut history);
        assert!(file.path.is_none());
        history.add("SELECT 2").unwrap();
        file.save(&mut history);
        assert!(path.is_dir());
        fs::remove_dir_all(directory).unwrap();
    }
}
