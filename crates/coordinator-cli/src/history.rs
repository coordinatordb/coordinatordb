/*!
 * Interactive client command history backed by `system.client_history` on the server.
 *
 * When a terminal session starts, [`ServerHistory::open`] asks the server for up to
 * [`MAX_ENTRIES`] newest entries belonging to the authenticated user and loads them
 * into rustyline's in-memory history (oldest first). After each submitted input line,
 * [`ServerHistory::append`] sends newly recorded entries to the server, where they are
 * persisted inside `system-head.cdb` / `system-data-N.cdb` (and exposed through `SELECT * FROM system.client_history`).
 *
 * No local `cdb-client-history` file is created on disk. If loading or saving history
 * fails, the error line is printed once to stderr and the session continues with
 * in-memory history only. Piped input and `--query` keep no history.
 */

use rustyline::history::{DefaultHistory, History};

/** Maximum history entries kept per user, matching `system.client_history`. */
pub const MAX_ENTRIES: usize = coordinator::MAX_CLIENT_HISTORY_ENTRIES;

/**
 * Transport seam used by [`ServerHistory`] to load and append entries over the
 * active server connection (or an in-memory stub in unit tests).
 */
pub trait HistoryTransport {
    /**
     * Fetch up to `limit` newest history commands for the session user, oldest first.
     *
     * # Errors
     *
     * A pre-formatted single-line error message suitable for stderr.
     */
    fn load_history(&self, limit: usize) -> Result<Vec<String>, String>;

    /**
     * Persist `entries` in chronological order into `system.client_history`.
     *
     * # Errors
     *
     * A pre-formatted single-line error message suitable for stderr.
     */
    fn append_history(&self, entries: &[String]) -> Result<(), String>;

    /**
     * Flush any buffered history entries on the server into `system.client_history`.
     *
     * # Errors
     *
     * A pre-formatted single-line error message suitable for stderr.
     */
    fn flush_history(&self) -> Result<(), String> {
        Ok(())
    }
}

/**
 * Server-backed history state for one interactive terminal session.
 *
 * Stays enabled as long as loading and appending succeed; after the first server or
 * transport error it reports that line once and disables further remote writes so
 * the session continues uninterrupted with in-memory history.
 */
pub struct ServerHistory {
    enabled: bool,
    dirty: bool,
}

impl ServerHistory {
    /**
     * Load the authenticated user's persisted entries from the server into `history`.
     *
     * Entries are added oldest-first so Up recalls the most recent command first.
     * On failure, prints the error line to stderr and returns a disabled handle.
     */
    pub fn open(transport: &dyn HistoryTransport, history: &mut DefaultHistory) -> Self {
        match transport.load_history(MAX_ENTRIES) {
            Ok(entries) => {
                for entry in entries {
                    let _ = history.add_owned(entry);
                }
                Self {
                    enabled: true,
                    dirty: false,
                }
            }
            Err(line) => {
                eprintln!("{line}");
                Self {
                    enabled: false,
                    dirty: false,
                }
            }
        }
    }

    /**
     * Append newly recorded `entries` to `system.client_history` on the server.
     *
     * Does nothing when `entries` is empty or remote persistence was disabled after an
     * earlier error.
     */
    pub fn append(&mut self, transport: &dyn HistoryTransport, entries: &[String]) {
        if !self.enabled || entries.is_empty() {
            return;
        }
        if let Err(line) = transport.append_history(entries) {
            eprintln!("{line}");
            self.enabled = false;
        } else {
            self.dirty = true;
        }
    }

    /**
     * Synchronously flush any history entries appended during this session before exit.
     *
     * Skips the round-trip when nothing was appended or remote persistence is disabled.
     */
    pub fn flush(&mut self, transport: &dyn HistoryTransport) {
        if !self.enabled || !self.dirty {
            return;
        }
        self.dirty = false;
        if let Err(line) = transport.flush_history() {
            eprintln!("{line}");
            self.enabled = false;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator::Connection;
    use rustyline::Config;
    use std::cell::{Cell, RefCell};

    fn new_history(limit: usize) -> DefaultHistory {
        let config = Config::builder()
            .max_history_size(limit)
            .unwrap()
            .history_ignore_dups(true)
            .unwrap()
            .build();
        DefaultHistory::with_config(&config)
    }

    fn entries(history: &DefaultHistory) -> Vec<&str> {
        history.iter().map(String::as_str).collect()
    }

    struct ConnectionTransport<'a> {
        db: &'a Connection,
        user: &'a str,
    }

    impl HistoryTransport for ConnectionTransport<'_> {
        fn load_history(&self, limit: usize) -> Result<Vec<String>, String> {
            self.db
                .load_client_history(self.user, limit)
                .map_err(|e| e.to_string())
        }

        fn append_history(&self, entries: &[String]) -> Result<(), String> {
            let refs: Vec<&str> = entries.iter().map(String::as_str).collect();
            self.db
                .append_client_history(self.user, &refs, 1_700_000_000)
                .map(|_| ())
                .map_err(|e| e.to_string())
        }
    }

    #[test]
    fn round_trips_multiline_entries_through_system_client_history() {
        let mut db = Connection::open_in_memory().unwrap();
        let transport = ConnectionTransport {
            db: &db,
            user: "alice",
        };
        let mut h = new_history(MAX_ENTRIES);
        let mut store = ServerHistory::open(&transport, &mut h);
        assert!(h.is_empty());

        let batch = vec![
            "SELECT 1 AS a,\n  2 AS b".to_owned(),
            r"SELECT '\n' AS backslash".to_owned(),
        ];
        for entry in &batch {
            h.add(entry).unwrap();
        }
        store.append(&transport, &batch);

        // A fresh session for the same user loads the exact multiline entries.
        let mut reopened = new_history(MAX_ENTRIES);
        let _ = ServerHistory::open(&transport, &mut reopened);
        assert_eq!(
            entries(&reopened),
            ["SELECT 1 AS a,\n  2 AS b", r"SELECT '\n' AS backslash"]
        );

        // And `system.client_history` exposes them to SQL queries.
        let result = db
            .query("SELECT user_name, command FROM system.client_history ORDER BY entry_id")
            .unwrap();
        assert_eq!(result.rows.len(), 2);
        assert_eq!(result.rows[0][0], coordinator::Value::string("alice"));
        assert_eq!(
            result.rows[0][1],
            coordinator::Value::string("SELECT 1 AS a,\n  2 AS b")
        );
    }

    #[test]
    fn consoles_side_by_side_keep_each_others_entries() {
        let db = Connection::open_in_memory().unwrap();
        db.append_client_history("default", &["earlier"], 1)
            .unwrap();
        let transport = ConnectionTransport {
            db: &db,
            user: "default",
        };
        let (mut first, mut second) = (new_history(MAX_ENTRIES), new_history(MAX_ENTRIES));
        let mut first_store = ServerHistory::open(&transport, &mut first);
        let mut second_store = ServerHistory::open(&transport, &mut second);

        first.add("a").unwrap();
        first_store.append(&transport, &["a".to_owned()]);
        second.add("b").unwrap();
        second_store.append(&transport, &["b".to_owned()]);
        first.add("c").unwrap();
        first_store.append(&transport, &["c".to_owned()]);

        let mut third = new_history(MAX_ENTRIES);
        let _ = ServerHistory::open(&transport, &mut third);
        assert_eq!(entries(&third), ["earlier", "a", "b", "c"]);
        assert_eq!(entries(&first), ["earlier", "a", "c"]);
        assert_eq!(entries(&second), ["earlier", "b"]);
    }

    #[test]
    fn transport_failure_disables_remote_writes_after_first_error() {
        struct FailingTransport {
            fail_load: bool,
            fail_append: bool,
            append_calls: Cell<usize>,
            appended: RefCell<Vec<String>>,
        }

        impl HistoryTransport for FailingTransport {
            fn load_history(&self, _limit: usize) -> Result<Vec<String>, String> {
                if self.fail_load {
                    Err("load failed".to_owned())
                } else {
                    Ok(Vec::new())
                }
            }

            fn append_history(&self, entries: &[String]) -> Result<(), String> {
                self.append_calls.set(self.append_calls.get() + 1);
                if self.fail_append {
                    Err("append failed".to_owned())
                } else {
                    self.appended.borrow_mut().extend(entries.iter().cloned());
                    Ok(())
                }
            }
        }

        // Load failure disables remote writes right away.
        let failing_load = FailingTransport {
            fail_load: true,
            fail_append: false,
            append_calls: Cell::new(0),
            appended: RefCell::new(Vec::new()),
        };
        let mut h = new_history(MAX_ENTRIES);
        let mut store = ServerHistory::open(&failing_load, &mut h);
        assert!(!store.enabled);
        store.append(&failing_load, &["SELECT 1".to_owned()]);
        assert_eq!(failing_load.append_calls.get(), 0);

        // Append failure is attempted once, then disabled.
        let failing_append = FailingTransport {
            fail_load: false,
            fail_append: true,
            append_calls: Cell::new(0),
            appended: RefCell::new(Vec::new()),
        };
        let mut store = ServerHistory::open(&failing_append, &mut h);
        assert!(store.enabled);
        store.append(&failing_append, &["SELECT 1".to_owned()]);
        store.append(&failing_append, &["SELECT 2".to_owned()]);
        assert!(!store.enabled);
        assert_eq!(failing_append.append_calls.get(), 1);
    }
}
