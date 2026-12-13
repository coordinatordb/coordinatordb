/*!
 * Process-local error telemetry behind `system.errors`.
 *
 * Constructing an [`Error`](crate::Error) records one local occurrence here. The
 * registry keeps only the latest details of each code and origin, so its memory use
 * does not grow with the number of failures. Query guards associate errors on their
 * thread with the same id that `system.running_queries` and the server log show.
 */

use crate::ErrorCode;
use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{OnceLock, PoisonError, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

/** The most native frames retained for one latest error. */
const TRACE_LIMIT: usize = 64;

thread_local! {
    /** The query whose code is running on this thread, innermost first through guards. */
    static QUERY_ID: RefCell<String> = const { RefCell::new(String::new()) };
}

/**
 * Associates errors constructed on the current thread with a query until this guard
 * drops. Nested guards restore the enclosing query, including on worker threads. The
 * guard is not `Send`: it must drop on the thread whose slot it changed.
 *
 * # Examples
 *
 * ```
 * use coordinator_types::{Error, ErrorCode, ErrorQueryContext, error_snapshot};
 *
 * let before = error_snapshot(false, None);
 * let previous = before
 *     .iter()
 *     .find(|error| error.code == ErrorCode::UnknownTable && !error.remote)
 *     .map_or(0, |error| error.value);
 * {
 *     let _query = ErrorQueryContext::enter("example-query".to_owned());
 *     let _error = Error::new(ErrorCode::UnknownTable, "Unknown table example");
 * }
 * let after = error_snapshot(false, None);
 * let recorded = after
 *     .iter()
 *     .find(|error| error.code == ErrorCode::UnknownTable && !error.remote)
 *     .expect("the constructed error was recorded");
 * assert!(recorded.value > previous);
 * ```
 */
#[derive(Debug)]
pub struct ErrorQueryContext {
    /** The id to restore when this scope ends. */
    previous: String,
    /** A thread-local guard must never restore another thread's slot. */
    _not_send: std::marker::PhantomData<std::rc::Rc<()>>,
}

impl ErrorQueryContext {
    /** Enter `id`, returning the guard that restores the previous thread-local id. */
    pub fn enter(id: String) -> Self {
        let previous = QUERY_ID.with(|current| std::mem::replace(&mut *current.borrow_mut(), id));
        Self {
            previous,
            _not_send: std::marker::PhantomData,
        }
    }
}

impl Drop for ErrorQueryContext {
    fn drop(&mut self) {
        QUERY_ID.with(|current| {
            *current.borrow_mut() = std::mem::take(&mut self.previous);
        });
    }
}

/** One row of error telemetry, before symbolization of its native trace. */
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SystemError {
    /** The permanent error identity. */
    pub code: ErrorCode,
    /** How many times this code and origin were constructed. */
    pub value: u64,
    /** The latest occurrence, in seconds since the Unix epoch; zero without one. */
    pub last_error_time: u64,
    /** The latest bare message; empty without an occurrence. */
    pub last_error_message: std::sync::Arc<str>,
    /** Native instruction addresses of the latest occurrence. */
    pub last_error_trace: std::sync::Arc<[u64]>,
    /** Whether the error came from a remote query rather than this process. */
    pub remote: bool,
    /** The query running on the constructing thread, if one was registered. */
    pub query_id: std::sync::Arc<str>,
}

/** The latest details, shared cheaply with every projected snapshot row. */
#[derive(Debug, Clone, Default)]
struct Details {
    occurrence: u64,
    time: u64,
    message: std::sync::Arc<str>,
    trace: std::sync::Arc<[u64]>,
    query_id: std::sync::Arc<str>,
}

/** The count and latest details of one code and origin. */
#[derive(Debug, Clone, Default)]
struct Latest {
    count: u64,
    details: std::sync::Arc<Details>,
}

/** A fixed-size registry: two origins for every permanent error code. */
#[derive(Debug)]
pub(crate) struct ErrorStats {
    slots: RwLock<Vec<[Latest; 2]>>,
    next_occurrence: AtomicU64,
}

impl Default for ErrorStats {
    fn default() -> Self {
        Self {
            slots: RwLock::new(
                ErrorCode::ALL
                    .iter()
                    .map(|_| [Latest::default(), Latest::default()])
                    .collect(),
            ),
            next_occurrence: AtomicU64::new(0),
        }
    }
}

impl ErrorStats {
    /** Record one construction, capturing diagnostics before taking the registry lock. */
    fn record(&self, code: ErrorCode, message: &str, remote: bool) -> u64 {
        let occurrence = self.next_occurrence.fetch_add(1, Ordering::Relaxed) + 1;
        let trace = capture_trace();
        let query_id = QUERY_ID.with(|id| id.borrow().clone());
        let time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_secs());
        let mut slots = self.slots.write().unwrap_or_else(PoisonError::into_inner);
        let latest = &mut slots[index_of(code)][usize::from(remote)];
        latest.count = latest.count.saturating_add(1);
        // Capturing a stack can finish out of order on another thread. The newest
        // occurrence id, not lock acquisition order, decides which details are latest.
        if occurrence > latest.details.occurrence {
            latest.details = std::sync::Arc::new(Details {
                occurrence,
                time,
                message: std::sync::Arc::from(message),
                trace: trace.into(),
                query_id: std::sync::Arc::from(query_id),
            });
        }
        occurrence
    }

    /** Show the final wrapped message only while this is still the latest occurrence. */
    fn update_message(&self, code: ErrorCode, occurrence: u64, message: &str) {
        let mut slots = self.slots.write().unwrap_or_else(PoisonError::into_inner);
        let latest = &mut slots[index_of(code)][0];
        if latest.details.occurrence == occurrence {
            let mut details = (*latest.details).clone();
            details.message = std::sync::Arc::from(message);
            latest.details = std::sync::Arc::new(details);
        }
    }

    /** Clone a filtered snapshot; diagnostic fields are reference-counted, not deep-copied. */
    fn snapshot(&self, include_zero: bool, names: Option<&[Vec<u8>]>) -> Vec<SystemError> {
        let slots = self.slots.read().unwrap_or_else(PoisonError::into_inner);
        let mut out = Vec::new();
        for (index, code) in ErrorCode::ALL.iter().copied().enumerate() {
            if names.is_some_and(|names| {
                names
                    .binary_search_by(|name| name.as_slice().cmp(code.name().as_bytes()))
                    .is_err()
            }) {
                continue;
            }
            for remote in [false, true] {
                let latest = &slots[index][usize::from(remote)];
                if include_zero || latest.count != 0 {
                    out.push(SystemError {
                        code,
                        value: latest.count,
                        last_error_time: latest.details.time,
                        last_error_message: latest.details.message.clone(),
                        last_error_trace: latest.details.trace.clone(),
                        remote,
                        query_id: latest.details.query_id.clone(),
                    });
                }
            }
        }
        out
    }
}

/** The position of `code` in the fixed registry and in every snapshot pair. */
fn index_of(code: ErrorCode) -> usize {
    ErrorCode::ALL
        .iter()
        .position(|candidate| *candidate == code)
        .expect("every error code is in ErrorCode::ALL")
}

/** The registry shared by every connection in this process. */
fn global() -> &'static ErrorStats {
    static GLOBAL: OnceLock<ErrorStats> = OnceLock::new();
    GLOBAL.get_or_init(ErrorStats::default)
}

/** Record one local error constructed by [`Error::new`](crate::Error::new). */
pub(crate) fn record_error(code: ErrorCode, message: &str) -> u64 {
    global().record(code, message, false)
}

/** Update this occurrence's latest local message after error wrapping. */
pub(crate) fn update_error_message(code: ErrorCode, occurrence: u64, message: &str) {
    global().update_message(code, occurrence, message);
}

/**
 * Clone the process-local error snapshot. With `include_zero`, every code has a local
 * and a remote row; otherwise only codes with a nonzero counter appear. `names`
 * is a sorted, deduplicated list that restricts rows by permanent error name before
 * any row is constructed; `None` lists every name.
 */
pub fn error_snapshot(include_zero: bool, names: Option<&[Vec<u8>]>) -> Vec<SystemError> {
    global().snapshot(include_zero, names)
}

/** Capture at most [`TRACE_LIMIT`] native instruction addresses. */
fn capture_trace() -> Vec<u64> {
    let mut trace = Vec::new();
    backtrace::trace(|frame| {
        trace.push(frame.ip() as u64);
        trace.len() < TRACE_LIMIT
    });
    trace
}

/**
 * Resolve native addresses to demangled symbol names and `file:line` strings. Both
 * arrays are empty when no frame resolves; otherwise they align with `trace` and use
 * empty strings for individually unresolved frames.
 */
pub fn resolve_error_trace(trace: &[u64]) -> (Vec<String>, Vec<String>) {
    let mut symbols = Vec::with_capacity(trace.len());
    let mut lines = Vec::with_capacity(trace.len());
    for address in trace {
        let mut symbol_name = None;
        let mut source_line = None;
        backtrace::resolve(*address as *mut std::ffi::c_void, |symbol| {
            if symbol_name.is_none() {
                symbol_name = symbol.name().map(|name| name.to_string());
            }
            if source_line.is_none() {
                source_line = symbol.filename().map(|path| match symbol.lineno() {
                    Some(line) => format!("{}:{line}", path.display()),
                    None => path.display().to_string(),
                });
            }
        });
        symbols.push(symbol_name);
        lines.push(source_line);
    }
    (resolved_values(symbols), resolved_values(lines))
}

/** Empty when every frame is unresolved, otherwise one aligned string per frame. */
fn resolved_values(values: Vec<Option<String>>) -> Vec<String> {
    if values.iter().all(Option::is_none) {
        Vec::new()
    } else {
        values
            .into_iter()
            .map(|value| value.unwrap_or_default())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unresolved_diagnostic_dimensions_are_independently_empty() {
        assert_eq!(resolved_values(vec![None, None]), Vec::<String>::new());
        assert_eq!(
            resolved_values(vec![Some("symbol".to_owned()), None]),
            ["symbol".to_owned(), String::new()]
        );
        let (symbols, lines) = resolve_error_trace(&[]);
        assert!(symbols.is_empty() && lines.is_empty());
    }

    #[test]
    fn public_errors_count_once_and_keep_the_final_message_and_query_id() {
        let _query = ErrorQueryContext::enter("public-error-test".to_owned());
        let error = crate::Error::new(ErrorCode::ClusterDoesntExist, "first");
        let cloned = error.clone();
        let wrapped = crate::Error::report(&cloned)
            .with_context("wrapped")
            .with_suffix("suffix");
        assert_eq!(wrapped.message(), "wrapped: first suffix");
        let names = vec![b"CLUSTER_DOESNT_EXIST".to_vec()];
        let rows = error_snapshot(false, Some(&names));
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.value, 1);
        assert_eq!(row.last_error_message.as_ref(), "wrapped: first suffix");
        assert_eq!(row.query_id.as_ref(), "public-error-test");
        assert!(row.last_error_time > 0);
        assert!(!row.last_error_trace.is_empty());
        assert!(error_snapshot(false, Some(&[b"NOT_A_CODE".to_vec()])).is_empty());
    }

    #[test]
    fn construction_counts_once_and_wrapping_only_updates_the_message() {
        let stats = ErrorStats::default();
        let occurrence = stats.record(ErrorCode::UnknownTable, "Unknown table first", false);
        stats.update_message(
            ErrorCode::UnknownTable,
            occurrence,
            "while planning: Unknown table first",
        );
        let rows = stats.snapshot(false, None);
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.code, ErrorCode::UnknownTable);
        assert_eq!(row.value, 1);
        assert_eq!(
            row.last_error_message.as_ref(),
            "while planning: Unknown table first"
        );
        assert!(!row.remote);
        assert!(row.last_error_time > 0);
        assert!(!row.last_error_trace.is_empty());
    }

    #[test]
    fn wrapping_an_older_error_does_not_overwrite_a_newer_occurrence() {
        let stats = ErrorStats::default();
        let first = stats.record(ErrorCode::UnknownTable, "first", false);
        stats.record(ErrorCode::UnknownTable, "second", false);
        stats.update_message(ErrorCode::UnknownTable, first, "stale wrapper");
        let rows = stats.snapshot(false, None);
        assert_eq!(rows[0].value, 2);
        assert_eq!(rows[0].last_error_message.as_ref(), "second");
    }

    #[test]
    fn zero_rows_cover_both_origins_and_triggered_rows_cover_only_nonempty_slots() {
        let stats = ErrorStats::default();
        assert!(stats.snapshot(false, None).is_empty());
        let zero = stats.snapshot(true, None);
        assert_eq!(zero.len(), ErrorCode::ALL.len() * 2);
        assert!(
            zero.as_chunks::<2>()
                .0
                .iter()
                .all(|pair| !pair[0].remote && pair[1].remote)
        );
        assert!(zero.iter().all(|row| {
            row.value == 0
                && row.last_error_time == 0
                && row.last_error_message.is_empty()
                && row.last_error_trace.is_empty()
                && row.query_id.is_empty()
        }));

        stats.record(ErrorCode::UnknownTable, "remote failure", true);
        let rows = stats.snapshot(false, None);
        assert_eq!(rows.len(), 1);
        assert!(rows[0].remote);
        assert_eq!(rows[0].value, 1);
    }

    #[test]
    fn nested_query_guards_restore_the_enclosing_id() {
        let outer = ErrorQueryContext::enter("outer".to_owned());
        assert_eq!(QUERY_ID.with(|id| id.borrow().clone()), "outer");
        {
            let _inner = ErrorQueryContext::enter("inner".to_owned());
            assert_eq!(QUERY_ID.with(|id| id.borrow().clone()), "inner");
        }
        assert_eq!(QUERY_ID.with(|id| id.borrow().clone()), "outer");
        drop(outer);
        assert!(QUERY_ID.with(|id| id.borrow().is_empty()));
    }

    #[test]
    fn query_context_is_thread_local() {
        let _outer = ErrorQueryContext::enter("outer".to_owned());
        std::thread::spawn(|| {
            assert!(QUERY_ID.with(|id| id.borrow().is_empty()));
            let _worker = ErrorQueryContext::enter("worker".to_owned());
            assert_eq!(QUERY_ID.with(|id| id.borrow().clone()), "worker");
        })
        .join()
        .unwrap();
        assert_eq!(QUERY_ID.with(|id| id.borrow().clone()), "outer");
    }
}
