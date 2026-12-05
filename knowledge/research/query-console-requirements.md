# Query console requirements

This document defines CoordinatorDB console and SQL name-handling requirements.
It is a behavioral specification, not a record of external runtime results or a
claim that every requirement has been implemented. Verify current behavior with
`coordinator-cli` and `coordinator-sql` tests.

## Names and SQL tokens

- Match keywords without regard to ASCII case, including `ENGINE` and `SETTINGS`.
  Accept whitespace and comments between compound keyword tokens.
- Preserve identifier spelling. Resolve engine names by their registered case;
  `Memory` is valid while `memory` is an unknown engine.
- Accept optional `=` in engine clauses and empty parentheses for engines that
  take no arguments: `ENGINE Memory`, `ENGINE = Memory`, and `ENGINE Memory()`.
- Resolve function and type names using each registry entry's case rules. Aliases
  have their own metadata. Never lowercase an entire query to perform lookup.
- Canonicalize `ARRAY(...)` and `MAP(...)` case-insensitively while applying nested
  type rules recursively. Explicit enum definitions and aliases retain their
  per-form case rules.
- Preserve quoted identifiers, strings, comments, and dollar-quoted text when
  locating statement boundaries. Semicolons inside these tokens are data.

## Input and submission

- Select interactive mode for terminal input without batch query sources. Accept
  repeated queries, positional SQL, and ordered query files; reject conflicting
  query and file sources. Allow a batch prelude followed by an interactive session.
- Split scripts into statements by default. `--multiquery` is an obsolete no-op.
- Ordinary interactive Enter submits without requiring a semicolon. `--multiline`
  waits for a delimiter; preserve pasted multiline text and explicit continuation.
- Execute statements sequentially and display each result. Earlier successful
  statements keep their effects when a later statement fails.
- Accept a final statement without a semicolon. Ignore comments-only batch tails.
  Report a standalone or leading empty statement as an empty query. Accept repeated
  semicolons after a valid statement without manufacturing trailing queries.

## Statement and data boundaries

- Share tokenization rules between parsing and script splitting, including nested
  block comments and supported line-comment and heredoc forms.
- Send one statement at a time through the console protocol. Keep enough parsed
  information on the client to select output and handle streaming INSERT input.
- Let the sql_values decoder locate the end of inline rows. Preserve semicolons in
  quoted values. Other inline formats end at a blank line, rather than an arbitrary
  semicolon; the remainder of an input without a blank line belongs to its data.
- With a query argument and piped INSERT data, feed stdin to the input decoder.
  Apply the same typed input pipeline to inline and piped data.

## Errors and output

- By default, batch execution reports the first error and exits nonzero. Interactive
  execution reports the error, stops the submission, and returns to the prompt.
- `--ignore-error` reports failures, continues at a safe statement boundary, and
  returns success after the batch despite ignored statement failures.
- Accept query settings as command-line options and keep setting-name rules separate
  from keyword matching. Preserve exact ErrorCode values across output channels.
- Default to `table` interactively and `tsv` in batch. Support explicit output formats
  and `one_field_per_line` output. In interactive mode, terminal `\G` and `\G;` select `one_field_per_line`
  and are stripped before SQL parsing; reject a conflicting explicit format.
- Render typed result rows on the client. Verify stdout, stderr, effects of earlier
  statements, session survival, and zero/nonzero exit status in console tests.

## Implementation locations

- `crates/coordinator-cli/src/args.rs`: query sources, options, and input modes.
- `crates/coordinator-cli/src/input.rs`: interactive submission state.
- `crates/coordinator-cli/src/script.rs`: sequential statement execution.
- `crates/coordinator-cli/src/client.rs`: protocol requests and result rendering.
- `crates/coordinator-sql/src/token.rs`: shared lexical rules.
- `crates/coordinator-sql/src/parser/`: statement grammar and name preservation.
