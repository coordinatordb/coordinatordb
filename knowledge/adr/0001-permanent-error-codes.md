# ADR 0001: Error codes

Status: accepted

## Context

Errors carried only a coarse kind (`Sql`, `Format`, `Io`, `Constraint`) and a message.
A client that needed to know *what* went wrong had to search the message text, and
the command-line client did exactly that: it decided whether a statement was
incomplete by looking for `unterminated` or `near end of input` in the text. Any
rewording broke callers, and the same cause could surface with different kinds from
different statements (a missing schema read as "Unknown table" from `SELECT` but as
"unknown database" from `CREATE`).

## Decision

Every error carries an `ErrorCode`: a number and a name from one registry
(`crates/coordinator-types/src/error_code.rs`), listed in `knowledge/errors.md`.

- **Supported causes have stable numbers and names.** New codes are appended at the
  end of their thousands range when their causes are implemented. During MVP, unused
  codes are removed with their features. The registry, published list, documentation
  and SQL coverage are updated together; tests check that they agree.
- **The code is chosen where the error is detected.** The detecting code knows the
  cause; nothing downstream infers a code from the message. One cause gets one code in
  every statement that hits it. A wrapper that adds context keeps the code and uses
  the inner `message()`, never its `Display`.
- **Fallback codes are for unknown causes only.** `SQL_ERROR` and
  `CONSTRAINT_VIOLATION` exist for errors whose kind is not known; engine code does
  not raise them, and a seam test enforces that. `UNKNOWN_ERROR` is for foreign errors
  at the edges.
- **The numbers are our own.** External protocols do not shape the registry.
- **One text format everywhere:**
  `CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: Unknown table users`.

### Representation

`Error` is `Box<Repr { code: ErrorCode, message: Cow<'static, str> }>`.

- The box keeps `Error` one pointer wide, so `Result<T, Error>` stays small on the hot
  path where errors are rare; the allocation happens only when an error is built.
- `Cow<'static, str>` keeps fixed messages free of allocation.
- The category is computed from the code's thousands digit instead of being stored,
  so it can never disagree with the code.

## Consequences

- Clients branch on `error_code()` (or the number on the wire) and can treat the
  message as free text.
- Adding a kind of error means adding a registry entry, a documentation row, and SQL
  cases in `crates/coordinator/tests/error_codes.rs`; the tests fail until all three
  agree.
- Messages may be reworded without breaking callers.
