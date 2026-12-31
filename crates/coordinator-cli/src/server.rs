/*!
 * `coordinatordb serve`: one database directory, many TCP and HTTP clients.
 *
 * The native and HTTP listeners bind independently and become ready together. Both
 * authenticate against the live SQL RBAC store even when HTTP is disabled. Native HELLO
 * keeps a stateful SQL session; HTTP requests use fresh lightweight sessions over shared
 * server state and a persistent pool of bounded streaming workers. `/play` connects each
 * browser tab to a real native client on its own pseudo-terminal.
 *
 * Each native client gets its own thread and its own [`Connection`]. A statement commits as
 * soon as it succeeds, and the other clients see its changes from then on.
 *
 * Connections share the server catalog and table storage. Reads use statement
 * snapshots, INSERT appends through the target table, and catalog changes use the
 * catalog's DDL lock. The server adds no request-wide writer gate.
 *
 * A session starts with the client's hello (see `protocol`); the server answers
 * with its release and the database name, which the client shows in its banner
 * and prompt.
 *
 * Besides SQL, a client may ask for the Tab completions of the statement it is
 * typing; they are computed on the same connection (see `complete`).
 *
 * The server logs as records on the console and, as `<logger>` in the
 * configuration file says, in its log files (see `config` and `log`):
 *
 * * `Application` (the main thread): the startup steps, and a startup failure as a
 *   `Fatal` record.
 * * `TCPServer`: a client connecting and leaving (the client's thread), and a
 *   failure to accept a client or to start its thread as an `Error` (the main
 *   thread).
 * * `executeQuery` (the client's thread): every query starts with a `Debug` record
 *   with a fresh query id, `(from <peer>)` and then the SQL on its own lines. Success
 *   adds a `Debug` completion with the returned row count and elapsed time; failure
 *   adds an `Error` record with the elapsed time. Both carry the query start's id.
 * * `TCPHandler` (the client's thread): every other error the client is sent, and a
 *   session that ends on a failure (a broken socket, a torn or oversized frame).
 *
 * An `Error` record is one line: it starts with exactly the line the client prints
 * (see [`reject`]) and ends with `(from <peer>)`; a query adds `(in query: <sql>)`
 * and `(elapsed: <seconds> sec)`, with control characters escaped as in every error
 * line (see `error_line`). Only the SQL of a query-start `Debug` record keeps its line breaks.
 *
 * # Examples
 *
 * ```text
 * 2026.10.22 18:44:28.331955 [ 37071967 ] {} <Information> TCPServer: (from 127.0.0.1:53130) Client connected.
 * 2026.10.22 18:44:28.332410 [ 37071967 ] {3367f7cf-386d-4b39-b909-a335c4ec903c} <Debug> executeQuery: (from 127.0.0.1:53130)
 * SELECT * FROM nope
 * 2026.10.22 18:44:28.333602 [ 37071967 ] {3367f7cf-386d-4b39-b909-a335c4ec903c} <Error> executeQuery: CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table nope (from 127.0.0.1:53130) (in query: SELECT * FROM nope) (elapsed: 0.001 sec)
 * 2026.10.22 18:44:30.104512 [ 37071967 ] {} <Information> TCPServer: (from 127.0.0.1:53130) Client disconnected.
 * ```
 */

mod admission;
mod connection;
mod dispatch;
mod insert;
mod lifecycle;
mod query;
mod shard_rpc;
mod worker;

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) use admission::Counter;
pub(crate) use admission::{Admission, Permit, ServerAuthCounters};
pub(crate) use insert::{InsertDecoder, append_insert_rows, flush_insert_rows};
pub use lifecycle::serve;
pub(crate) use lifecycle::{default_config, default_database, validate_log_paths};

use crate::error_line::OneLine;
use crate::log::Logger;
use crate::protocol::{decode_error, error_response_with_limit};
use coordinator::Error;
use std::time::Duration;

/** Bounded outgoing frame chunks buffered between a streaming SQL worker and an async TCP socket. */
const STREAM_OUT_FRAMES: usize = 4;
/** Bounded incoming INSERT data frames buffered between an async TCP socket and an ingest worker. */
const STREAM_IN_FRAMES: usize = 4;

/**
 * How long to wait after a failed `accept`. Errors such as "too many open files"
 * repeat until a client leaves; the pause keeps the loop from spinning on them.
 */
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(100);

/** The product name in the first startup record (`Starting CoordinatorDB 0.1.0`). */
const SERVER_NAME: &str = "CoordinatorDB";

/** The source of the server-wide log records: the startup steps and a startup failure. */
const APPLICATION: Logger = Logger::new("Application");

/**
 * The source of the records about clients as connections: a client connecting and
 * leaving, and the failures to accept one or to start its thread.
 */
const TCP_SERVER: Logger = Logger::new("TCPServer");

/** The source of the records about query starts, successful completions, and failures. */
pub(crate) const EXECUTE_QUERY: Logger = Logger::new("executeQuery");

/** The source of the records about the other failures of a session. */
const TCP_HANDLER: Logger = Logger::new("TCPHandler");

/**
 * Build the error response for a request that is not a query, and log it as an
 * `Error` record of `TCPHandler`: the client's line, then `(from <peer>)`.
 *
 * # Examples
 *
 * ```text
 * let payload = refuse("127.0.0.1:53130", &Error::new(ErrorCode::ProtocolError, "expected a hello request"));
 * // {} <Error> TCPHandler: CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: expected a hello request (from 127.0.0.1:53130)
 * ```
 */
fn refuse(peer: &str, error: &Error, max_message_size: usize) -> Vec<u8> {
    reject(error, max_message_size, |line| {
        TCP_HANDLER.error(format_args!("{} (from {peer})", OneLine(line)))
    })
}

/**
 * Build the error response for `error` and hand its line to `log`.
 *
 * The line is read back from the encoded response, so the log holds exactly the
 * line the client prints, also when [`error_response`] replaced an oversized error
 * with `RESPONSE_TOO_LARGE`. `log` gets the line unescaped; it prints it through
 * `error_line::OneLine`, as the client does.
 *
 * # Returns
 *
 * The response payload to send.
 *
 * # Examples
 *
 * ```text
 * let payload = reject(&error, |line| TCP_HANDLER.error(format_args!("{} (from {peer})", OneLine(line))));
 * ```
 */
fn reject(error: &Error, max_message_size: usize, log: impl FnOnce(&str)) -> Vec<u8> {
    let payload = error_response_with_limit(error, max_message_size);
    // `error_response` always writes the status byte, the code, and UTF-8 text.
    if let Some((_, text)) = decode_error(&payload[1..]) {
        log(text);
    }
    payload
}
