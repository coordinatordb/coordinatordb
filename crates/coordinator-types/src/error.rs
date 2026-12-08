use crate::error_code::{ErrorCategory, ErrorCode};
use std::borrow::Cow;
use std::fmt;
use std::io;

/**
 * The exception label in the `Display` form:
 * `CoordinatorDB::Exception [code=N name=NAME]: message`.
 */
const EXCEPTION: &str = "CoordinatorDB::Exception";

/**
 * The engine-wide error: a permanent [`ErrorCode`] and a message. Every fallible
 * function in the workspace returns [`Result`].
 *
 * The code is chosen at the site that detects the error ([`Error::new`]); it is never
 * derived from the message. The category ([`Error::category`]) follows from the code.
 *
 * The error is one pointer wide: the code, message, and telemetry occurrence live
 * behind a `Box`, so `Result<(), Error>` is 8 bytes and `Result<u32, Error>` is
 * returned in registers on the hot path. The boxed error body costs one allocation;
 * telemetry separately records the message and captures a native stack on this cold
 * path for `system.errors`. A `&'static str` message is stored without copying it.
 *
 * `Display` prints the full form every channel uses,
 * `CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table t`;
 * [`message`](Error::message) is the bare text.
 *
 * # Examples
 *
 * Build errors with a code, convert `std::io::Error` with `?`, and branch on the code:
 *
 * ```
 * use coordinator_types::{Error, ErrorCode, Result};
 *
 * fn read_header(path: &std::path::Path) -> Result<Vec<u8>> {
 *     let bytes = std::fs::read(path)?; // std::io::Error becomes IO_ERROR
 *     if bytes.len() < 100 {
 *         return Err(Error::format("file is shorter than a database header"));
 *     }
 *     Ok(bytes)
 * }
 *
 * let missing = std::env::temp_dir().join(format!("types-doc-missing-{}", std::process::id()));
 * assert_eq!(read_header(&missing).unwrap_err().error_code(), ErrorCode::IoError);
 *
 * let err = Error::new(ErrorCode::UnknownTable, "Unknown table t");
 * assert_eq!((err.code(), err.name(), err.message()), (1002, "UNKNOWN_TABLE", "Unknown table t"));
 * assert_eq!(
 *     err.to_string(),
 *     "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table t"
 * );
 * ```
 */
#[derive(Clone)]
pub struct Error(Box<Repr>);

/** The boxed body of an [`Error`]. */
#[derive(Clone)]
struct Repr {
    /** What kind of error this is. */
    code: ErrorCode,
    /** The details of this case, without the code wrapper. */
    message: Cow<'static, str>,
    /** Its telemetry occurrence, shared by clones so late wrapping cannot update a newer error. */
    occurrence: u64,
}

// The point of the box: an `Error` costs one pointer in every `Result` it rides in.
const _: () = assert!(std::mem::size_of::<Error>() == std::mem::size_of::<usize>());
const _: () = assert!(std::mem::size_of::<Result<()>>() == std::mem::size_of::<usize>());

impl Error {
    /**
     * Build an error with `code` and `message`, and record one local occurrence
     * in the process-local snapshot behind `system.errors`.
     *
     * # Arguments
     *
     * * `code` - The kind of error, chosen where the error is detected.
     * * `message` - The details of this case (`"Unknown table users"`); a
     *   `&'static str` is stored without copying.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::{Error, ErrorCode};
     *
     * let err = Error::new(ErrorCode::UnknownColumn, format!("Unknown column {}", "x"));
     * assert_eq!(err.code(), 1003);
     * assert_eq!(err.message(), "Unknown column x");
     * ```
     */
    pub fn new(code: ErrorCode, message: impl Into<Cow<'static, str>>) -> Error {
        let message = message.into();
        let occurrence = crate::error_stats::record_error(code, &message);
        Error(Box::new(Repr {
            code,
            message,
            occurrence,
        }))
    }

    /**
     * Build an [`ErrorCode::InternalError`]: the engine broke one of its own
     * invariants. SQL cannot cause it; reaching it is a bug.
     */
    pub fn internal(message: impl Into<Cow<'static, str>>) -> Error {
        Error::new(ErrorCode::InternalError, message)
    }

    /**
     * Build an [`ErrorCode::SqlError`], the fallback of the SQL category. Use it only
     * where the cause of a statement failure is truly unknown; every known cause has
     * its own code (see `docs/operations/error-codes.mdx`).
     *
     * # Examples
     *
     * ```
     * use coordinator_types::{Error, ErrorCode};
     *
     * // The text does not pick the code: this stays SQL_ERROR.
     * assert_eq!(Error::sql("Unknown table x").error_code(), ErrorCode::SqlError);
     * ```
     */
    pub fn sql(message: impl Into<Cow<'static, str>>) -> Error {
        Error::new(ErrorCode::SqlError, message)
    }

    pub fn format(message: impl Into<Cow<'static, str>>) -> Error {
        Error::new(ErrorCode::FormatError, message)
    }

    /** Build an [`ErrorCode::IoError`]: reading or writing storage failed. */
    pub fn io(message: impl Into<Cow<'static, str>>) -> Error {
        Error::new(ErrorCode::IoError, message)
    }

    /**
     * Build the constraint error of `kind`: the code is
     * [`kind.error_code()`](ConstraintKind::error_code) and the message is the
     * kind's [`message_prefix`](ConstraintKind::message_prefix), followed by
     * `": detail"` when `detail` is not empty.
     *
     * # Arguments
     *
     * * `kind` - The class of constraint that failed.
     * * `detail` - The offending object, e.g. `"t.c"` for a column or an index's
     *   column list; an empty string leaves the bare phrase.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::{ConstraintKind, Error, ErrorCode};
     *
     * let err = Error::constraint(ConstraintKind::Check, "t");
     * assert_eq!(err.error_code(), ErrorCode::CheckViolation);
     * assert_eq!(err.message(), "Check constraint is violated: t");
     * ```
     */
    pub fn constraint(kind: ConstraintKind, detail: impl AsRef<str>) -> Error {
        let detail = detail.as_ref();
        let message: Cow<'static, str> = if detail.is_empty() {
            Cow::Borrowed(kind.message_prefix())
        } else {
            Cow::Owned(format!("{}: {}", kind.message_prefix(), detail))
        };
        Error::new(kind.error_code(), message)
    }

    /**
     * Turn any error, typically one from the standard library or a dependency, into
     * an [`Error`] without reading its text.
     *
     * The error and its [`source`](std::error::Error::source) chain are searched in
     * order:
     *
     * 1. A link that is an [`Error`] (or an `io::Error` wrapping one, which
     *    `source()` itself would skip) is returned as it is, code and message.
     * 2. Otherwise, if any link is an `io::Error`, the result is
     *    [`ErrorCode::IoError`].
     * 3. Otherwise it is [`ErrorCode::UnknownError`].
     *
     * In cases 2 and 3 the message is the outermost error's `Display` text.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::{Error, ErrorCode};
     *
     * let ours = Error::new(ErrorCode::ProtocolError, "frame exceeds the 16 MiB limit");
     * let wrapped = std::io::Error::other(ours);
     * assert_eq!(Error::report(&wrapped).error_code(), ErrorCode::ProtocolError);
     *
     * let refused = std::io::Error::from(std::io::ErrorKind::ConnectionRefused);
     * assert_eq!(Error::report(&refused).error_code(), ErrorCode::IoError);
     *
     * let not_utf8 = String::from_utf8(vec![0xff]).unwrap_err();
     * assert_eq!(Error::report(&not_utf8).error_code(), ErrorCode::UnknownError);
     * ```
     */
    pub fn report(error: &(dyn std::error::Error + 'static)) -> Error {
        let mut saw_io = false;
        let mut link = Some(error);
        while let Some(current) = link {
            if let Some(own) = current.downcast_ref::<Error>() {
                return own.clone();
            }
            if let Some(io_error) = current.downcast_ref::<io::Error>() {
                saw_io = true;
                if let Some(own) = io_error
                    .get_ref()
                    .and_then(|inner| inner.downcast_ref::<Error>())
                {
                    return own.clone();
                }
            }
            link = current.source();
        }
        let code = if saw_io {
            ErrorCode::IoError
        } else {
            ErrorCode::UnknownError
        };
        Error::new(code, error.to_string())
    }

    /** The permanent number of the code, e.g. `1002`. */
    pub fn code(&self) -> u16 {
        self.0.code.number()
    }

    /** The symbolic name of the code, e.g. `"UNKNOWN_TABLE"`. */
    pub fn name(&self) -> &'static str {
        self.0.code.name()
    }

    /** The code. */
    pub fn error_code(&self) -> ErrorCode {
        self.0.code
    }

    /**
     * The category of the code, e.g. [`ErrorCategory::Constraint`] for every constraint
     * violation.
     */
    pub fn category(&self) -> ErrorCategory {
        self.0.code.category()
    }

    /** The bare message, without the code, name, and exception wrapper of `Display`. */
    pub fn message(&self) -> &str {
        &self.0.message
    }

    /**
     * Keep the code and prefix the message with `context`: the message becomes
     * `"{context}: {message}"`. Use it where a caller knows more about *where* the
     * error happened but nothing new about *what* it is.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::{Error, ErrorCode};
     *
     * let err = Error::format("bad page header").with_context("cannot open app.db");
     * assert_eq!(err.error_code(), ErrorCode::FormatError);
     * assert_eq!(err.message(), "cannot open app.db: bad page header");
     * ```
     */
    pub fn with_context(mut self, context: impl fmt::Display) -> Error {
        self.0.message = Cow::Owned(format!("{context}: {}", self.0.message));
        crate::error_stats::update_error_message(self.0.code, self.0.occurrence, &self.0.message);
        self
    }

    /**
     * Keep the code and append `suffix` to the message: it becomes `"{message} {suffix}"`.
     * This is [`Error::with_context`] for the places the engine puts the context after
     * the message, as a JSON value's reader names the path it was reading.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::{Error, ErrorCode};
     *
     * let err = Error::new(ErrorCode::IncorrectData, "cannot convert Int64 value 300 to UInt8")
     *     .with_suffix("(while reading path a)");
     * assert_eq!(err.error_code(), ErrorCode::IncorrectData);
     * assert_eq!(err.message(), "cannot convert Int64 value 300 to UInt8 (while reading path a)");
     * ```
     */
    pub fn with_suffix(mut self, suffix: impl fmt::Display) -> Error {
        self.0.message = Cow::Owned(format!("{} {suffix}", self.0.message));
        crate::error_stats::update_error_message(self.0.code, self.0.occurrence, &self.0.message);
        self
    }
}

/** The full form every channel shows: `CoordinatorDB::Exception [code=N name=NAME]: message`. */
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{EXCEPTION} [code={} name={}]: {}",
            self.code(),
            self.name(),
            self.message()
        )
    }
}

/** `Error { code: 1002, name: "UNKNOWN_TABLE", message: "Unknown table t" }`. */
impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Error")
            .field("code", &self.code())
            .field("name", &self.name())
            .field("message", &self.message())
            .finish()
    }
}

impl std::error::Error for Error {}

/**
 * I/O failures become [`ErrorCode::IoError`] (keeping the OS message) so `?` works
 * across the storage layer. An `io::Error` that wraps an [`Error`]
 * (`io::Error::other(err)`) gives that error back unchanged, code included.
 */
impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        if error.get_ref().is_some_and(|inner| inner.is::<Error>()) {
            if let Some(Ok(own)) = error.into_inner().map(|inner| inner.downcast::<Error>()) {
                return *own;
            }
            // Unreachable: the inner error was just checked to be an `Error`.
            return Error::internal("io::Error lost the wrapped engine error");
        }
        Error::new(ErrorCode::IoError, error.to_string())
    }
}

/** `std::result::Result` with the engine's [`Error`]; the return type of every fallible API. */
pub type Result<T> = std::result::Result<T, Error>;

/**
 * The class of constraint that failed. The kind is chosen at the point the
 * violation is detected (the executor), where the context to name it exists; it
 * fixes both the error code and the message phrase.
 */
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConstraintKind {
    /** A CHECK expression evaluated to false. */
    Check,
}

impl ConstraintKind {
    /**
     * The error code of a violation of this kind.
     *
     * # Examples
     *
     * ```
     * use coordinator_types::{ConstraintKind, ErrorCode};
     *
     * assert_eq!(ConstraintKind::Check.error_code(), ErrorCode::CheckViolation);
     * ```
     */
    pub const fn error_code(self) -> ErrorCode {
        ErrorCode::CheckViolation
    }

    pub fn message_prefix(self) -> &'static str {
        "Check constraint is violated"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /** A foreign error with a `source`, to walk a chain without `io::Error`. */
    #[derive(Debug)]
    struct Wrapper {
        inner: Box<dyn std::error::Error + Send + Sync>,
    }

    impl fmt::Display for Wrapper {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "wrapper around: {}", self.inner)
        }
    }

    impl std::error::Error for Wrapper {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(&*self.inner)
        }
    }

    #[test]
    fn display_is_the_full_exception_form() {
        let err = Error::new(ErrorCode::UnknownTable, "Unknown table users");
        assert_eq!(
            err.to_string(),
            "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table users"
        );
        assert_eq!(err.message(), "Unknown table users");
        assert_eq!((err.code(), err.name()), (1002, "UNKNOWN_TABLE"));
    }

    #[test]
    fn the_code_does_not_depend_on_the_text() {
        let first = Error::new(ErrorCode::UnknownTable, "Unknown table a");
        let second = Error::new(ErrorCode::UnknownTable, "table b is gone");
        assert_eq!(first.code(), second.code());
        // The fallback stays the fallback whatever its message says.
        assert_eq!(Error::sql("Unknown table x").code(), 1000);
        assert_eq!(
            Error::sql("database is locked").error_code(),
            ErrorCode::SqlError
        );
    }

    #[test]
    fn constraint_constructor_carries_code_and_message() {
        let error = Error::constraint(ConstraintKind::Check, "t.id");
        assert_eq!(error.error_code(), ErrorCode::CheckViolation);
        assert_eq!(error.message(), "Check constraint is violated: t.id");
    }

    #[test]
    fn empty_detail_omits_separator() {
        let err = Error::constraint(ConstraintKind::Check, "");
        assert_eq!(err.message(), "Check constraint is violated");
    }

    #[test]
    fn report_keeps_the_code_of_an_engine_error_in_the_chain() {
        let ours = Error::new(ErrorCode::UnknownTable, "Unknown table t");
        // Directly, wrapped in io::Error (whose `source()` skips it), and deeper.
        assert_eq!(Error::report(&ours).error_code(), ErrorCode::UnknownTable);
        let io_wrapped = io::Error::other(ours.clone());
        assert_eq!(
            Error::report(&io_wrapped).error_code(),
            ErrorCode::UnknownTable
        );
        let deep = Wrapper {
            inner: Box::new(Wrapper {
                inner: Box::new(ours),
            }),
        };
        let reported = Error::report(&deep);
        assert_eq!(reported.error_code(), ErrorCode::UnknownTable);
        assert_eq!(reported.message(), "Unknown table t");
    }

    #[test]
    fn report_maps_foreign_io_and_other_errors() {
        let refused = io::Error::new(io::ErrorKind::ConnectionRefused, "refused");
        assert_eq!(Error::report(&refused).code(), 3000);
        let behind = Wrapper {
            inner: Box::new(io::Error::other("disk")),
        };
        let reported = Error::report(&behind);
        assert_eq!(reported.code(), 3000);
        assert_eq!(reported.message(), "wrapper around: disk");
        let other = String::from_utf8(vec![0xff]).unwrap_err();
        assert_eq!(Error::report(&other).code(), 5000);
    }

    #[test]
    fn io_error_conversion() {
        let err: Error = io::Error::other("disk").into();
        assert_eq!(
            (err.error_code(), err.message()),
            (ErrorCode::IoError, "disk")
        );
        let ours = Error::new(ErrorCode::DatabaseInUse, "data directory is in use");
        let back: Error = io::Error::other(ours).into();
        assert_eq!(
            (back.error_code(), back.message()),
            (ErrorCode::DatabaseInUse, "data directory is in use")
        );
    }

    #[test]
    fn with_context_keeps_the_code() {
        let err = Error::io("disk full").with_context("cannot open a.db");
        assert_eq!(
            (err.error_code(), err.message()),
            (ErrorCode::IoError, "cannot open a.db: disk full")
        );
    }
}
