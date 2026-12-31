/*!
 * End-to-end tests of the `coordinatordb` executable: a real `coordinatordb serve`
 * process on a free port with a database in a temporary directory, driven by
 * `coordinatordb client` processes with piped stdin or on a pseudo-terminal, and by
 * raw native-protocol and HTTP sockets, including Playground delivery and authentication.
 *
 * Covered: values and data surviving a server restart, a client session that goes
 * on after an SQL error and ends at `exit`, the default database directory `data` next
 * to the executable whatever the current directory, a second server on the same database
 * refused with `DATABASE_IN_USE`, clients sharing the schema and the rows, the refused
 * transaction statements, statement boundaries in multi-line input
 * (comments, `;` inside literals, statements without a final `;`),
 * the one-shot `--query` form with its exit codes, Tab completion requests
 * answered from the client's own session, the hello that opens every session, the
 * `help` manual in the client, the history file of a client on a pseudo-terminal
 * (recorded, recalled with Up, untouched by piped input), the server log (the startup records, a record from
 * the client's thread when a client connects and leaves, a record with a query id
 * for every query), the log files of the configuration file (the default
 * `config.xml` in the working directory or next to the executable, the levels, the
 * error log, rotation by size
 * with numbered archives, invalid configurations), and errors: the code and the
 * line in every error response, the same line on the client's stderr and in the
 * server's `Error` record, the frame limits in both directions, and the client's
 * own errors against fake servers.
 */

#[path = "cli/harness.rs"]
mod harness;

#[path = "cli/auth_tests.rs"]
mod auth_tests;
#[path = "cli/chart_tests.rs"]
mod chart_tests;
#[path = "cli/client_tests.rs"]
mod client_tests;
#[path = "cli/config_logging_tests.rs"]
mod config_logging_tests;
#[path = "cli/daemon_tests.rs"]
mod daemon_tests;
#[path = "cli/formats_tests.rs"]
mod formats_tests;
#[path = "cli/http_tests.rs"]
mod http_tests;
#[path = "cli/playground_tests.rs"]
mod playground_tests;
#[path = "cli/protocol_tests.rs"]
mod protocol_tests;
#[path = "cli/reload_tests.rs"]
mod reload_tests;
#[path = "cli/sessions_tests.rs"]
mod sessions_tests;
#[path = "cli/terminal_tests.rs"]
mod terminal_tests;
