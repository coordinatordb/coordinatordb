# Error codes

Every error CoordinatorDB reports has three parts:

- a **number**, such as `1002`;
- a **name**, such as `UNKNOWN_TABLE`;
- a **message** with the details of this one case, such as `Unknown table users`.

The number and the name say what kind of error it is. Active codes keep their
numbers and names, so a client can rely on them across releases.
The message is for people. Its wording may change between releases.

## Format

An error prints as one line:

```text
CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table users
```

The `coordinator` client, the server log, the wire protocol, and the Rust API
(`Display` of `coordinator::Error`) all use this format (see
[Where errors appear](#where-errors-appear)).

## Identifying an error

Identify an error by its number, never by its message text.

In Rust, `Error::error_code()` returns the `ErrorCode`, `Error::code()` the number,
`Error::name()` the name, and `Error::message()` the bare message:

```rust
use coordinator::{Connection, ErrorCode};

let mut db = Connection::open_in_memory()?;
let err = db.query("SELECT * FROM users").unwrap_err();
assert_eq!(err.error_code(), ErrorCode::UnknownTable);
assert_eq!(err.code(), 1002);
assert_eq!(err.message(), "Unknown table users");
```

The code is chosen where the error is detected, so one cause has one code whichever
statement hits it. For example, a database name that does not exist is
`UNKNOWN_DATABASE` wherever a statement resolves it.

`0` is not a code. It means success where a numeric slot needs a value.

## Where errors appear

The same line reaches every place an error is reported.

**Rust API.** `Connection::execute` and `Connection::query` return `Err(Error)`;
`Display` gives the line, and the accessors above give its parts.

**Wire protocol.** An error response is a status byte `1`, the code as a 2-byte
big-endian number, then the line in UTF-8. It answers a hello, a query, or a
completion request alike:

```text
00 00 00 4B  01  03 EA  "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table t"
```

A program reads the number; the client prints the line. The layout is part of
protocol version 5. A frame carries at most 16 MiB, so:

- a result set or an error line too large for a response becomes
  `RESPONSE_TOO_LARGE` (the replacement names the original code);
- the client does not send SQL too large for a request and reports
  `REQUEST_TOO_LARGE` instead;
- a peer that breaks the protocol (an unknown request kind, a hello for another
  protocol version) gets `PROTOCOL_ERROR`;
- a frame header that announces more than the limit gets no response: the server
  ends the session and logs `PROTOCOL_ERROR`.

**`coordinator-db client` and `coordinator-db --query`.** Every error prints to stderr
as its line and nothing else. A server error prints exactly as the server sent it,
even when its code is newer than the client. The client's own errors use the same
format: `CONFIGURATION_ERROR` for bad arguments (including an `--addr` that is not
`HOST:PORT`), `IO_ERROR` when the server cannot be reached or closes the
connection, `PROTOCOL_ERROR` for a response it cannot read, `INVALID_ARGUMENT` for
`help` with an unknown topic. An SQL error does not end an interactive session;
`--query` exits with code 1 after one.

A printed line never spans several lines. Control characters in it, such as a
newline in a quoted table name or a terminal escape sequence, print escaped as `\n`
or `\u{1b}`; the wire protocol carries the text as it is.

**Server log.** `coordinator-db serve` logs every error it sends as an `Error`
record, on stderr and in its error log file (`<errorlog>` in `config.xml`). The
message starts with the line exactly as the client prints it and names the client
with `(from <address>)`:

- a failed query is an `executeQuery` record that carries the query id of the
  query's `Debug` record and ends with `(in query: <sql>) (elapsed: <seconds> sec)`;
  the duration covers query execution and result encoding, with three decimal places;
- any other error is a `TCPHandler` record: a malformed request, a hello refused
  because the database cannot be opened for the client (`cannot open ...`, with the
  engine's code), or a session that ends on a failure (a broken socket, an
  oversized frame).

An `Error` record is always one line: control characters in the line and in the
SQL print escaped. A startup error (`cannot listen on ...`, `cannot open ...`) is a
`Fatal` record of `Application`, after which the server exits with code 1. An error
before the log is set up, such as an invalid configuration file
(`CONFIGURATION_ERROR`), prints as its bare line.

```text
2026.10.22 18:44:28.333602 [ 37071967 ] {3367f7cf-386d-4b39-b909-a335c4ec903c} <Error> executeQuery: CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table nope (from 127.0.0.1:53130) (in query: SELECT * FROM nope) (elapsed: 0.001 sec)
2026.10.22 18:44:29.104512 [ 37071967 ] {} <Error> TCPHandler: CoordinatorDB::Exception [code=5001 name=PROTOCOL_ERROR]: unknown request kind (from 127.0.0.1:53130)
```

## Error statistics

`system.errors` is a virtual, read-only table over process-local error statistics. It
has no stored data and starts empty when the server process starts. Constructing an
error increments the counter for its code, including when another layer later catches
and handles that error, so a counter does not necessarily mean a client query failed.

By default the table contains only nonzero counters, with local and remote errors in
separate rows. Set `system_events_show_zero_values = 1` in the session or in a
statement's `SETTINGS` clause to include both origins of every registered code.
CoordinatorDB currently has no distributed-query error path, so all recorded errors
are local (`is_remote_error = 0`).

Each row contains the latest error's time, final wrapped message, native stack
addresses, and query id when one was active. `last_message_template` is empty because errors store
an already formatted message rather than a format template. Symbol names and
`file:line` entries are resolved only when their columns are read and are empty when
native unwinding or debug information is unavailable.

```sql
SELECT error_name, error_code, occurrences, last_seen_at, last_message, query_id
FROM system.errors
WHERE occurrences > 0
ORDER BY error_code;

SELECT count()
FROM system.errors
SETTINGS system_events_show_zero_values = 1;
```

## Categories

The thousands digit of a code is its category (`Error::category()`). Branch on the
category when every code of a class is handled the same way.

| Range | Category | Meaning |
|---|---|---|
| 1000–1999 | SQL | The query or its SQL text cannot run as written. |
| 2000–2999 | Format | Catalog metadata or table data is corrupt. |
| 3000–3999 | I/O | Storage or network input/output failed. |
| 4000–4999 | Constraint | A write violated a constraint. |
| 5000–5999 | Server | The server, the wire protocol, or the engine itself failed. |
| 6000–6999 | Resource limit | A statement went past a limit set on what it may use. |

## Registry

| Code | Name | Category | Meaning |
|---:|---|---|---|
| 1000 | `SQL_ERROR` | SQL | A statement failed for a reason no more specific code describes. Fallback only; the engine does not raise it. |
| 1001 | `SYNTAX_ERROR` | SQL | The SQL text does not follow the grammar. |
| 1002 | `UNKNOWN_TABLE` | SQL | A statement names a table (or a table-like source) that does not exist. |
| 1003 | `UNKNOWN_COLUMN` | SQL | A statement names a column that no source in scope has, or a subcolumn its column's type does not have (`n.zz`, `m.size1` of a `Map` of scalars). |
| 1004 | `UNKNOWN_DATABASE` | SQL | A database qualifier names a database that does not exist. |
| 1005 | `UNKNOWN_INDEX` | SQL | A statement names an index that does not exist. |
| 1006 | `UNKNOWN_VIEW` | SQL | A statement names a view that does not exist. |
| 1008 | `UNKNOWN_FUNCTION` | SQL | A statement calls a function (scalar, aggregate, window, or table-valued) that does not exist, or an `AggregateFunction` or `SimpleAggregateFunction` type names an aggregate that does not exist. |
| 1010 | `OBJECT_ALREADY_EXISTS` | SQL | A CREATE or RENAME target name is already in use. |
| 1011 | `AMBIGUOUS_COLUMN` | SQL | A column name matches columns of more than one source in scope. |
| 1012 | `INVALID_ARGUMENT` | SQL | A value given to a function, clause, or command is not acceptable there. |
| 1013 | `UNSUPPORTED_FEATURE` | SQL | The statement uses a feature the engine does not implement. |
| 1014 | `INVALID_TRANSACTION_STATE` | SQL | The operation does not fit the state of the transaction: `COMMIT` or `ROLLBACK` with no transaction open, since every statement commits on its own, with no multi-statement transaction support. |
| 1017 | `READ_ONLY` | SQL | A statement modifies a protected system object or explicitly writes a REALIZED column. |
| 1018 | `TYPE_MISMATCH` | SQL | A value has the wrong type for where it is used. |
| 1021 | `STRING_TOO_LONG` | SQL | A string or blob result is larger than the engine allows. |
| 1025 | `INCORRECT_DATA` | SQL | Input data handed to a function or read as a `JSON` value is malformed: text that is not valid JSON, a JSON value that is not an object, a duplicate path, nesting deeper than 1000 levels, a declared path whose value its type cannot hold; or text that is no value of any member of the `Variant` it is read as. |
| 1026 | `INCOMPLETE_INPUT` | SQL | The SQL text ends before the statement does: an open quote or literal, or a statement cut short. |
| 1027 | `COLUMN_COUNT_MISMATCH` | SQL | Two column lists that must be the same width are not. |
| 1028 | `WRONG_ARGUMENT_COUNT` | SQL | A function is called with a number of arguments it does not accept. |
| 1029 | `FUNCTION_MISUSE` | SQL | A function or a function modifier is used where it is not allowed, such as an aggregate in `WHERE` or an invalid chain of aggregate combinators (`sumStateState`). |
| 1030 | `UNKNOWN_WINDOW` | SQL | `OVER name` or a window definition refers to a window that is not defined. |
| 1031 | `CIRCULAR_REFERENCE` | SQL | A definition refers to itself: a view, a generated column, or a window chain. |
| 1032 | `SQL_LIMIT_EXCEEDED` | SQL | A statement exceeds a fixed engine limit on nesting depth, terms, source tables, or its configured input-spool bytes. |
| 1033 | `INVALID_DEFINITION` | SQL | A table, index, view, CTE, or window definition breaks a rule of its statement. |
| 1035 | `DEPENDENT_OBJECTS_EXIST` | SQL | A `DROP` or `ALTER` is refused because other objects depend on the target. |
| 1036 | `DUPLICATE_COLUMN` | SQL | The same column name is given twice where names must be unique. |
| 1037 | `UNKNOWN_TYPE` | SQL | A type name names no data type family, or spells a case-sensitive family in the wrong case. |
| 1038 | `INVALID_TYPE_DEFINITION` | SQL | A data type has invalid parameters or an invalid nesting: `Decimal(77, 2)`, `FixedString(0)`, `Nullable(Array(T))`, a Nullable `Map` key, a Variant inside a Variant, `LowCardinality` over a type a dictionary cannot hold (such as a `Decimal`, an `Enum` or an `Array`), a `NULL` or `NOT NULL` modifier on a column of a Nullable type, parameters for an aggregate that takes none in an `AggregateFunction` type, a `SimpleAggregateFunction(f, T)` whose `f` does not give `T`, a `JSON` declaration with an invalid `SKIP REGEXP`, a declared path under a `SKIP` path, or a declared path of a type JSON cannot be read as (`Nothing`, a `Map` with non-string keys). |
| 1039 | `DATA_TYPE_CANNOT_BE_USED_IN_TABLES` | SQL | A data type that has no stored values (`Nothing`) is used as the type of a column. |
| 1040 | `ILLEGAL_TYPE_OF_ARGUMENT` | SQL | A function, operator, aggregate, clause, or index does not accept an argument of this type, or a step after a dot does not apply to the value before it (`.:T` after a value that is not `JSON`, a tuple element of an array). |
| 1041 | `NO_COMMON_TYPE` | SQL | Values of several types must share one type, and no common type exists. |
| 1042 | `CANNOT_CONVERT_TYPE` | SQL | A value cannot be converted to the target type: no conversion exists, the value is out of range for an exact conversion, or NULL is converted to a non-Nullable type. |
| 1043 | `CANNOT_PARSE_TEXT` | SQL | Text is not a valid value of the type it is parsed as, and no code of the type's family says more: an integer, a `Decimal`, or an interval that does not begin with a digit or a sign, a value followed by more text (`'1.5x'` as a `Float64`, `'1704450030.5'` as a `DateTime`), or any text `checked_cast` does not read as an integer of at most 64 bits. |
| 1044 | `UNKNOWN_ELEMENT_OF_ENUM` | SQL | A string or number is not an element of the Enum it is converted to. |
| 1045 | `DECIMAL_OVERFLOW` | SQL | A Decimal computation or conversion exceeds the range of its type. |
| 1046 | `TOO_LARGE_STRING_SIZE` | SQL | A value is longer than the `FixedString(N)` it is converted to. |
| 1047 | `ILLEGAL_DIVISION` | SQL | An integer division or remainder has a zero divisor. |
| 1048 | `UNKNOWN_TIMEZONE` | SQL | A type or a function names a time zone that does not exist. |
| 1049 | `SIZES_OF_ARRAYS_DONT_MATCH` | SQL | Arrays that must have one length do not: the arrays of a `Nested` structure's columns in a row written, the arrays `nested` zips, or an array converted to a `QBit` of another dimension. |
| 1050 | `SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY` | SQL | `LowCardinality` wraps a type it does not pay off for: a number, a date or time, an interval, or an IP address. It pays off for `String`, `FixedString` and `UUID`. |
| 1051 | `INCORRECT_RESULT_OF_SCALAR_SUBQUERY` | SQL | A scalar subquery returns no row, and its type cannot be `Nullable` (an array or a map), so no value stands for the missing row. |
| 1052 | `CANNOT_PARSE_NUMBER` | SQL | Text does not begin with the number it is parsed as: a float with no digit (`'x'`), an integer whose sign no digit follows (`'+'`) or that is negative for an unsigned type, or a `Decimal` whose exponent is malformed or out of range. |
| 1053 | `CANNOT_PARSE_BOOL` | SQL | Text parsed as a `Bool` is not `true`, `false`, or another word the conversion takes. |
| 1054 | `CANNOT_PARSE_DATE` | SQL | Text parsed as a `Date` or a `Date32` does not begin with a date. |
| 1055 | `CANNOT_PARSE_DATETIME` | SQL | Text parsed as a `DateTime`, a `DateTime64`, a `Time`, or a `Time64` does not begin with a date and time or a time, or its date is no calendar day. |
| 1056 | `CANNOT_PARSE_UUID` | SQL | Text parsed as a `UUID` does not begin with one. |
| 1057 | `CANNOT_PARSE_IPV4` | SQL | Text parsed as an `IPv4` is not an IPv4 address. |
| 1058 | `CANNOT_PARSE_IPV6` | SQL | Text parsed as an `IPv6` is not an IPv6 address. |
| 1059 | `CANNOT_READ_ARRAY_FROM_TEXT` | SQL | The text of an array does not begin with `[`, or a character other than a comma follows an element. |
| 1060 | `CANNOT_READ_MAP_FROM_TEXT` | SQL | In the text of a map, a character other than a comma follows an entry. |
| 1061 | `CANNOT_PARSE_INPUT_ASSERTION_FAILED` | SQL | The text of a composite value lacks a character its syntax needs at that place (the `(` or the commas of a tuple, the `{` or a `:` of a map, the quotes around a date), or ends before the value does. |
| 1062 | `CANNOT_PARSE_QUOTED_STRING` | SQL | A string in the text of a composite value is not a single-quoted string: the opening quote is missing, the closing one never comes, or an escape is malformed. |
| 1063 | `UNEXPECTED_DATA_AFTER_PARSED_VALUE` | SQL | More text follows the text of a whole array, tuple, or map. |
| 1064 | `ARGUMENT_OUT_OF_BOUND` | SQL | A position names no element of a tuple or of a `QBit` (`tuple_element((1, 2), 3)`), or the offset or the length of a `substring`-like function leaves the `Int64` range. |
| 1065 | `ATTEMPT_TO_READ_AFTER_EOF` | SQL | An integer, a `Decimal`, or an interval is parsed from empty text, a string compared with an integer is empty (or a lone `-` for a signed integer), or streaming binary_rows input ends inside a value. |
| 1066 | `UNSUPPORTED_COLLATION_LOCALE` | SQL | The locale of an `ORDER BY ... COLLATE 'locale'` is not one of the collation locales, or one of its keywords has a value the keyword does not take (`COLLATE 'en-u-ks-foo'`, `COLLATE 'en-u-kr-hira-kana'`). |
| 1067 | `BAD_COLLATION` | SQL | An `ORDER BY ... COLLATE 'locale'` key is not a `String`, nor a `Nullable`, `LowCardinality`, `Array`, or `Tuple` holding one, or an element of a tuple a query's `ORDER BY` builds is not one (`ORDER BY (name, id) COLLATE 'de'`). |
| 1068 | `EXPECTED_ALL_OR_DISTINCT` | SQL | A bare `UNION` joins two selects:, it must say `UNION ALL` or `UNION DISTINCT`. |
| 1069 | `TOO_DEEP_RECURSION` | SQL | A recursive CTE needs more than 1000 rounds of its recursive selects. |
| 1070 | `INVALID_LIMIT_EXPRESSION` | SQL | A `LIMIT` or `OFFSET` is not a constant of a native integer, `Bool`, or float type (`LIMIT x`, `LIMIT NULL`, `LIMIT '2'`), or its value is neither an integer that `UInt64` or `Int64` holds nor a fraction between 0 and 1 (`LIMIT 1.5`). |
| 1071 | `UNKNOWN_STORAGE` | SQL | `CREATE TABLE ... ENGINE = name` names no registered table engine, or a database being opened has a table of an engine that is not registered (the whole database then fails to open). Engine names are case-sensitive. |
| 1072 | `UNKNOWN_INDEX_TYPE` | SQL | `CREATE INDEX ... TYPE name(...)` names no registered index type. |
| 1073 | `UNKNOWN_SETTING` | SQL | A `SETTINGS` clause of `CREATE TABLE` or `CHANGE TABLE ... MODIFY SETTING` names a setting the table's engine does not have, or `SET` or the `SETTINGS` of a `SELECT` names a query setting that does not exist (`unknown setting max_threadz`). |
| 1074 | `INVALID_SETTING_VALUE` | SQL | A value in a `SETTINGS` clause, `MODIFY SETTING`, or `SET` is not one its setting takes. |
| 1075 | `INVALID_ENGINE_ARGUMENTS` | SQL | The arguments of `ENGINE = name(...)` are not the ones the engine takes (`ENGINE = Memory(1)`). |
| 1078 | `TEXT_INDEX_NOT_SUPPORTED_BY_ENGINE` | SQL | `CREATE INDEX ... TYPE` asks for a text index on a table whose engine keeps none. |
| 1079 | `UPDATE_DELETE_NOT_SUPPORTED_BY_ENGINE` | SQL | DELETE FROM targets a table whose engine does not support lightweight deletion. |
| 1085 | `SORTING_KEY_NOT_SUPPORTED_BY_ENGINE` | SQL | An `ORDER BY` or `PRIMARY KEY` storage clause of `CREATE TABLE` for an engine that keeps no sorting key (`ENGINE = Memory ORDER BY id`). |
| 1086 | `COLUMN_TYPE_NOT_SUPPORTED_BY_ENGINE` | SQL | `CREATE TABLE` or `CHANGE TABLE ... ADD COLUMN` declares a column of a type the table's engine cannot store. |
| 1088 | `SORTING_KEY_ELEMENT_NOT_A_STORED_COLUMN` | SQL | An element of a storage clause's `ORDER BY` or `PRIMARY KEY` is not a stored column of the table: an expression (`ORDER BY a + 1`), a constant, or an `ALIAS` column. |
| 1089 | `DUPLICATE_SORTING_KEY_COLUMN` | SQL | A column appears twice in a storage clause's `ORDER BY` or `PRIMARY KEY` (`ORDER BY (a, a)`). |
| 1090 | `PRIMARY_KEY_NOT_PREFIX_OF_SORTING_KEY` | SQL | A storage clause's `PRIMARY KEY` is not a prefix of its `ORDER BY` (`ORDER BY (a, b) PRIMARY KEY b`). |
| 1091 | `TOO_MANY_PARTS` | SQL | An `INSERT` into a `MergeColumns` table, or an `UPDATE` of one (which writes its new rows as a new part), when the table already has as many parts as its `part_limit` setting allows. `OPTIMIZE TABLE` merges parts and lowers the count. |
| 1092 | `ALTER_SETTINGS_NOT_SUPPORTED_BY_ENGINE` | SQL | `CHANGE TABLE ... MODIFY SETTING` on a table whose engine cannot change its settings (a custom engine without that capability). |
| 1093 | `READONLY_SETTING` | SQL | `CHANGE TABLE ... MODIFY SETTING` changes a setting the engine fixes at `CREATE TABLE` (`index_step` of a `MergeColumns` table); giving the value the definition already names is allowed. |
| 1094 | `SETTING_CONSTRAINT_VIOLATION` | SQL | The settings of `CREATE TABLE` or `CHANGE TABLE ... MODIFY SETTING` contradict each other: `min_rows` above `max_rows`, or `min_bytes` above `max_bytes`, of a `Memory` table (a minimum without its maximum is one, since 0 means no maximum). |
| 1095 | `MERGES_STOPPED` | SQL | `OPTIMIZE TABLE` of a table whose background maintenance is stopped (`SYSTEM STOP MERGES` of the table, or of every table): `merges of table t are stopped (SYSTEM STOP MERGES)`. `SYSTEM START MERGES` lets it run again. |
| 1096 | `ALTER_OF_COLUMN_IS_FORBIDDEN` | SQL | `CHANGE TABLE` changes a column the table's sorting key needs: ``Trying to ALTER DROP key a column which is a part of key expression.``, the same for `RENAME`, or `ALTER of key column a from type Int64 to type String is not safe because it can change the representation of primary key.` |
| 1097 | `CANNOT_UPDATE_COLUMN` | SQL | `CHANGE TABLE ... UPDATE` assigns a key column, a `REALIZED` column, or a column a materialized key depends on: ``Cannot UPDATE key column `a`.``; ``Cannot UPDATE materialized column `f`.``; ``Updated column `a` affects REALIZED column `k`, which is a key column. Cannot UPDATE it.`` |
| 1098 | `UNFINISHED` | SQL | A statement waiting for a mutation (`wait_for_mutations`, `wait_for_alter`, or a `RENAME COLUMN` waiting for the ones before it) gave up because a mutation failed or was killed. The failed mutation stays in `system.table_changes`, retrying, until `KILL MUTATION`. |
| 1099 | `MULTIPLE_ASSIGNMENTS_TO_COLUMN` | SQL | `CHANGE TABLE ... UPDATE` assigns one column twice: ``Multiple assignments in the single statement to column `c`.`` |
| 1100 | `NOT_FOUND_COLUMN_IN_BLOCK` | SQL | `CHANGE TABLE ... DROP`, `RENAME`, or `MODIFY COLUMN` names a column the table lacks: ``Wrong column name. Cannot find column `c` to drop.``; or `CHANGE TABLE ... UPDATE` of a `Memory` table assigns a column added after a block was written: `Not found column b2 in block. There are only columns: a, b.` |
| 1101 | `NOT_AN_AGGREGATE` | SQL | An aggregate query references a column that is neither a grouping key nor an aggregate argument. |
| 1102 | `FUNCTION_THROW_IF_VALUE_IS_NON_ZERO` | SQL | The condition passed to `throw_if` evaluated to a nonzero value. |
| 1103 | `TOO_LARGE_ARRAY_SIZE` | SQL | An array position, limit, or decoded aggregate state exceeds the function's native array-size limit. |
| 1104 | `CANNOT_EXTRACT_TABLE_STRUCTURE` | SQL | A schema-less table source has no matching objects or usable rows from which to infer its columns; specify the structure manually. |
| 1105 | `CLUSTER_DOESNT_EXIST` | SQL | A table function names a cluster that is not configured. |
| 1106 | `ACCESS_DENIED` | SQL | The authenticated user has no SELECT right on the named table, view, or dictionary. |
| 1107 | `UNKNOWN_DICTIONARY` | SQL | A table function or DDL statement names a dictionary that does not exist. |
| 1108 | `CONCURRENT_DDL` | SQL | A table's definition changed while an INSERT was writing it; retry the INSERT against the current definition. |
| 1109 | `UNKNOWN_PROJECTION` | SQL | Команда изменения таблицы называет несуществующую проекцию. |
| 2000 | `FORMAT_ERROR` | Format | Catalog metadata or stored table data is not a valid structure; a path opened as a database is a file, or bytes converted to an `AggregateFunction` type are not a state of its aggregate. |
| 2001 | `CHECKSUM_DOESNT_MATCH` | Format | A block of a table's data file does not match its checksum. |
| 2002 | `CANNOT_DECOMPRESS` | Format | A compressed block of a table's data file does not decompress to its recorded size, an external input stream is corrupt, truncated, or has trailing garbage, or its compression method is unknown. |
| 2003 | `TOO_MANY_UNEXPECTED_DATA_PARTS` | Format | A statement loads a `MergeColumns` table with more broken parts than its `max_broken_parts` and `max_broken_parts_bytes` settings allow. No part was moved; `CHANGE TABLE ... MODIFY SETTING` raises the limits. |
| 3000 | `IO_ERROR` | I/O | Reading or writing storage, or talking to a peer, failed. |
| 3002 | `DATABASE_IN_USE` | I/O | Another process has the database open: it holds the database directory's `LOCK` file. |
| 4000 | `CONSTRAINT_VIOLATION` | Constraint | A constraint failed and its kind is not known. Fallback only; the engine does not raise it. |
| 4004 | `CHECK_VIOLATION` | Constraint | A write made a CHECK expression false. |
| 4005 | `UNIQUE_VIOLATION` | Constraint | An INSERT, UPDATE, or cascading write repeats a non-NULL key declared UNIQUE. |
| 4006 | `FOREIGN_KEY_VIOLATION` | Constraint | A write leaves a referencing row without the required parent key, including a rejected NO ACTION or RESTRICT parent change. |
| 5000 | `UNKNOWN_ERROR` | Server | A failure from outside the engine whose kind is not known. Fallback only. |
| 5001 | `PROTOCOL_ERROR` | Server | A peer sent a message that breaks the wire protocol. |
| 5002 | `CONFIGURATION_ERROR` | Server | The command line or the configuration is invalid. |
| 5003 | `RESPONSE_TOO_LARGE` | Server | A response does not fit in the protocol's frame limit. |
| 5004 | `INTERNAL_ERROR` | Server | The engine broke one of its own invariants. A bug, never a user error. |
| 5006 | `REQUEST_TOO_LARGE` | Server | A request does not fit in the protocol's frame limit. |
| 5007 | `AUTHENTICATION_REQUIRED` | Server | HTTP-запрос или native HELLO не содержит необходимых credentials. |
| 5008 | `AUTHENTICATION_FAILED` | Server | HTTP Basic или native credentials имеют неверный формат, неизвестное имя пользователя или неправильный пароль. |
| 6001 | `QUERY_MEMORY_LIMIT_EXCEEDED` | Resource limit | A statement's buffered rows and states would need more memory than its `max_query_memory` setting allows. |
| 6002 | `SERVER_MEMORY_LIMIT_EXCEEDED` | Resource limit | A statement, cache, or maintenance task would exceed the process-wide tracked-memory budget in `max_server_memory`. |
| 6003 | `TOO_MANY_QUERIES` | Resource limit | A native query request arrives while the server already executes `max_running_queries` requests. |
| 6004 | `TOO_MANY_CONNECTIONS` | Resource limit | A client connects while the server already has `max_clients` accepted sessions. |
| 6005 | `TIMEOUT_EXCEEDED` | Resource limit | A statement exceeds its nonzero `max_query_time` deadline. |
| 6006 | `TOO_MANY_RETRIES_TO_FETCH_PARTS` | Resource limit | A `loop` source produced ten consecutive empty passes instead of rows. |
| 6007 | `QUERY_WAS_CANCELLED` | Resource limit | Cancellation of the running statement was requested through its query status. |

## Adding a code

1. Append the entry at the end of its range in the registry
   (`crates/coordinator-types/src/error_code.rs`).
2. Add the pair to the `PUBLISHED` identities in the same file's tests.
3. Add a row to the table above, and SQL cases to
   `crates/coordinator/tests/error_codes.rs` (or list the code there as not reachable
   from SQL, with the test that covers it).
