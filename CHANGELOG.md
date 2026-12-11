# Changelog
## 0.1.13 (2026-12-11)

### Features

#### Full distributed SQL execution across cluster shards (JOIN, CTE, subqueries, HAVING, windows, set ops, VIEW, CTAS)

Added full distributed SQL query execution across CoordinatorDB cluster shards with two-tier pushdown and streaming inter-node protocol v15:

- **Level-1 fast-path extensions:** Added two-stage `HAVING` pushdown over algebraic aggregates (`count`, `sum`, `min`, `max`, `avg`) and fast-path `UNION ALL`, and fixed snake_case/combinator aggregate name detection in `MergePlan`.
- **Level-2 universal distributed engine (`DistributedTableProvider`):** Added a neutral `DistributedTableProvider` seam in `coordinator-storage` and `DistributedTable` / SQL pushdown (`columns`, primary-key `key_ranges`, `prewhere` + local `residual_prewhere` fallback) in `coordinator-cluster`, enabling full distributed `JOIN`, `WITH` / `WITH RECURSIVE`, correlated/uncorrelated subqueries, window functions, `UNION`/`INTERSECT`/`EXCEPT`, `VIEW` expansion, mixed `TEMPORARY`/`system.*` joins, and `CREATE TABLE ... AS SELECT` (CTAS) on the single vectorized `BlockCursor` engine.
- **Native protocol v15 streaming (`REQUEST_QUERY_STREAM`):** Added multi-frame `STATUS_STREAM_HEADER` / `STATUS_STREAM_BATCH` / `STATUS_STREAM_END` streaming responses so cross-shard scans stream beyond the 16 MiB single-frame limit with automatic replica fallback and native HTTP streaming.

#### Multi-statement ACID transactions with MVCC Snapshot Isolation

Added full multi-statement ACID transactions across `MergeColumns`, `Memory`, and `AtomicCatalog`:

- **SQL syntax & savepoints:** `BEGIN [TRANSACTION] [READ WRITE | READ ONLY]`, `START TRANSACTION [READ WRITE | READ ONLY]`, `COMMIT [TRANSACTION]`, `ROLLBACK [TRANSACTION]`, `SAVEPOINT name`, `ROLLBACK [TRANSACTION] TO [SAVEPOINT] name`, `RELEASE [SAVEPOINT] name`, and `SET TRANSACTION READ WRITE | READ ONLY`.
- **MVCC Snapshot Isolation & First-Committer-Wins:** Non-blocking snapshots, immediate read-your-own-writes across `MergeColumns` and `Memory`, automatic rebase of disjoint row updates and `Memory` compactions, FK write-skew detection, and `TRANSACTION_CONFLICT` (`1110`) / `UNKNOWN_SAVEPOINT` (`1111`) error codes.
- **Transactional DDL & crash-safe commit log:** Copy-on-write catalog overlay (`CatalogTxOverlay`) committed atomically with storage engines through a single CRC32C-verified `tx_commit.log` in `system-head.cdb`.
- **Observability & transport integration:** Added `system.transactions`, single-request HTTP transaction support (`BEGIN; ...; COMMIT;`), and automatic rollback on disconnect or drop.

### Fixes

#### Fix `FixedString` to `Variant` cast, storage replication seam boundaries, and join/planner tests

- **`FixedString` to `Variant` casting:** Preserve raw NUL padding when parsing `FixedString` text into `Variant`, matching all 25,548 golden conversion cases.
- **Storage engine seam isolation:** Move replication and bootstrap hooks behind `StorageEngine` (`ReplicationBootstrapMode` and `EngineRegistry::engine_with_bootstrap_mode`) so `coordinator-engine` and `coordinator-cli` never reference concrete storage engine crates or hardcoded engine names outside `coordinator-engine/src/registry.rs`.
- **Join cost short-circuiting & planner/executor tests:** Short-circuit `should_swap_join` when the left child has no cost estimate, update the schemaless outer/anti join test to use a real schemed block input, and cover both non-nullable (filtered `sum`) and nullable (`CASE` preserved) branches in the conditional `sum` planner test.

## 0.1.12 (2026-12-10)

### Features

#### Add native Float16 data type

Added IEEE 754 binary16 `Float16` across the type system, columnar storage (`MergeColumns` and `Memory`), SQL expressions and aggregates, `to_float16*` conversion functions, `QBit(Float16, D)`, `vector_similarity` HNSW indexes over `Array(Float16)`, and Apache Arrow IPC, Parquet, NumPy (`<f2`/`>f2`), Protobuf, MessagePack, CSV, TSV, JSON Lines, and binary codecs.

## 0.1.11 (2026-12-10)

### Features

#### Per-shard primary-owned hybrid-log data replication

Added full per-shard primary->replica data replication for both `MergeColumns` (immutable part streaming with Merge Coalescing) and `Memory` (atomic delta frames and constraint-group commits), canonical UUID-preserving DDL replication, `async` and `semi_sync` (RPO=0) modes, Online Snapshot Bootstrap with bandwidth throttling, lag-aware `read_preference`, controlled `SYSTEM PROMOTE REPLICA` with epoch fencing against split-brain, `SYSTEM SYNC REPLICA` / `PAUSE` / `RESUME REPLICATION`, `system.replication_status`, extended `system.nodes` metrics, wire protocol v14, XML configuration, E2E multi-node tests, and production documentation.

## 0.1.10 (2026-12-10)

### Features

#### Global SQL user-defined scalar functions

Added `CREATE [OR REPLACE] FUNCTION [IF NOT EXISTS] name AS (params) -> expr`, `DROP FUNCTION [IF EXISTS] name`, `SHOW CREATE FUNCTION`, `EXISTS FUNCTION`, durable `user_defined/*.sql` catalog persistence, `system.sql_functions` integration, scoped vectorized binding, and cluster DDL broadcast.

## 0.1.9 (2026-12-10)

### Fixes

- Detect aggregate calls nested inside window `OVER` clauses (inline `PARTITION BY`/`ORDER BY`/frame bounds and named `WINDOW` definitions), window `FILTER` clauses, and query `ORDER BY` clauses when classifying aggregate queries so whole-table aggregate queries without `GROUP BY` plan as `Aggregate` instead of failing with `FUNCTION_MISUSE`.
- Allow `array_fold` to pass a `NULL` initial accumulator into its lambda and prevent `array_product` on `Decimal` arrays from overflowing into `NaN`.
- Fix `NULL` needle handling in `array_contains`, `array_index_of`, `array_count_equal`, and `array_remove`, and return `0` when `array_contains_all` checks a non-empty incompatible array against an empty array.
- Fix Arrow/Parquet inferred projections, IPC `EofReader` read boundaries, `UUID` fixed-binary endianness and string parsing, `FixedSizeBinary(0)` validation, and Arrow interval decoding.
- Fix `bit_shift_left` on `String` and `FixedString` (which shifted right instead of left and failed to clear on shifts >= bit length) and zero signed integer right-shifts whose count reaches the type's bit width.
- Fix block evaluation of `to_string(Bool)` (format `true`/`false` instead of `1`/`0`), fix block evaluation of temporal functions on `Nullable`/`LowCardinality` columns, unsigned `start_of_week` modes, dynamic `day_of_week` timezones, and `Nullable(String)` in `to_unix_timestamp`; fix duplicated adjacent characters in `random_printable_ascii` and validate `random_fixed_string` size bounds via `DataType::fixed_string`.
- Ensure `BlockRecursiveCteScan::refill` always pops the recursive CTE frame and clears working-table subquery caches when building or executing a recursive step fails.
- Fix empty T64 block encoding/decoding and reject malformed or nested transform chains in `coordinator-blocks`.
- Resolve unqualified `FOREIGN KEY ... REFERENCES` parent tables in the child table's database, re-validate and refresh relational constraints during `CHANGE TABLE`, and rewrite `RENAME COLUMN` structurally on the AST so types, engines, settings, functions, and referenced parent names are never corrupted.
- Skip the `sum(CASE WHEN cond THEN val ELSE 0 END)` -> filtered `sum` rewrite when the `CASE` type can hold `NULL` (so all-false groups return `0` instead of `NULL`), and drop always-`NULL` arguments in `bind_coalesce` before converting to non-`Nullable` composite targets (`Array`, `Tuple`, `Map`).
- Fix CRLF-terminated CSV inputs emitting a phantom trailing empty row (and empty-chunk `pending_cr` handling), fix backwards block-comment and `# ` comment parsing in SQL `VALUES` framing, allow zero-byte `Nested` elements in `value_codec`, and reject duplicate JSON typed paths in `type_codec`.
- Fix `format_datetime` unsigned underflow panic/corruption in `iso_year_week` on Fridays and weekends and duplicate minus sign on negative years, fix double timezone offset subtraction in `start_of_interval` for `SECOND`/`MINUTE` intervals in non-UTC zones, and fix `date_diff`/`age` sub-second differences on `Date`/`Date32` inputs.
- Restrict `NativeScan::accepts_integer_probe` to 8..=64-bit integer columns and deduplicate probe keys before building key spans/lists, and release memory reservations in `LimitCursor` and `BlockLimit` as buffered rows/blocks are discarded or drained.
- Spill or re-partition instead of aborting with `QUERY_MEMORY_LIMIT_EXCEEDED` when partitioned external aggregation hits the shared memory budget during buffering or bucket reduction, and guard `PairTable` reservation adjustment against underflow.
- Parse non-`String` map keys in `extract_json` according to `MapDef::key` instead of emitting `Value::String`, and support `BFloat16` and `QBit` columns in `extract_json` for `JSONEachRow` / `Regexp(Json)` inputs.
- Fix `file()` glob matching and enforce Playground namespace isolation after brace expansion.
- Fix `merge(...)` failing on widened composite (`Array`/`Map`/`Tuple`) columns by casting with `CastMode::Cast`, guard `inline_derived_filter` against dropping `aggregate_projection`/`projection_keys`/`null_maps`/`lengths` on inlined `SortingKeyScan` leaves, and fix join side classification and column rebasing for capturing and non-capturing `HigherOrderFunc` lambdas.
- Rebase non-capturing lambdas to `parameter_base = 0` (fixing `INTERNAL_ERROR` crashes when constant-folding higher-order calls in `FROM` queries and avoiding unnecessary outer-row copies), defer constant-folding errors inside skipped conditional branches, fix nested lambda capture detection, and prevent `shift_columns` from shifting lambda parameters.
- Accept NULL values for `LowCardinality(Nullable(T))` in delimited `FieldDecoder`, compact consumed prefix bytes in streaming `binary_rows` (`InputDecoder::binary`) so buffer memory stays bounded across unaligned chunks, and reject overlapping tuple/field CSV headers with `DUPLICATE_COLUMN`.
- Fix exact `Int256::MIN` vs `Float64` comparison boundary (replacing the misrounded `-5.789_604_461_865_809e76` literal with exact IEEE-754 `-2^255`), and prevent integer-overflow panics and post-2300 year-boundary transition misses in TZif / POSIX `TZ` parsing and evaluation.
- Fix integer hashing for negative signed integers and signed domains (`Decimal`, `Date32`, `DateTime64`, `Time`, `Enum`, `Interval`) in `cityhash64`/`uniqCombined`, fix multi-argument `uniqCombinedState` panicking on 64-bit hashes, and reject out-of-range HLL register ranks and invalid theta sketch thresholds as `FORMAT_ERROR`.
- Fix multi-row `ON UPDATE CASCADE` corruption on overlapping key updates and swaps by batching child changes per parent pass, invalidate cached constraint indexes after out-of-band `MemTable::commit` rewrites (such as `OPTIMIZE TABLE` compaction), reject truncated group journal record frames without panicking, and restore existing sequence numbers in `open_group_journal`.
- Fix QBit candidate-pruning optimization in `compile::vector::optimize` by replacing the stale CamelCase `name.ends_with("Transposed")` check with a direct `transposed` flag from the snake_case function match, and guard against re-optimizing scans that already hold a `qbit` probe.
- Return signed `Int64` values for `Date32` quantiles (`quantile`, `quantileTDigest`, `quantileDeterministic`) and fix the 4-byte `Date32` sample layout in `quantileDeterministic` state serialization.
- Return `""` for `regex_extract` with a constant empty pattern instead of rejecting it as non-constant, and check `MAX_FIELD` before allocating string/padding output in `format` and `printf`.
- Return the inner aggregate's empty value instead of `Value::Null` when a `-Null` aggregate's output type cannot hold `NULL` (such as `Array` or `Map`).
- Include partial trailing periods when folding repeating string cycles in `byte_sum` and `ShortStrings::remainder`, type-check the input string in `split_by_char`/`split_by_string`, bound `left_pad`/`right_pad` output size and unsigned lengths in `pad`/`repeat`, and compute `position_utf8` offsets directly on raw bytes via `utf8_chunks`.
- Support `Nested` columns inside composite types in `generateRandom` (fixing crashes on randomly generated schemas), preserve single-column `Tuple` values in `values(...)` with an explicit structure, and release `Pending` memory reservations when Arrow/Parquet batches are drained in `NativeArrowDecoder`.
- Clamp `DateTime -> Date`, `Date32`, and rescaled `DateTime64` conversions to their valid ranges (preventing `u64::MAX` dates in zones west of UTC and year `-0001` sub-second underflows), skip trailing fractional digits beyond 18 in best-effort datetime parsing, include nanosecond fractions in `infer_date_time` overflow checks, and trim `FixedString` NUL padding before parsing into `Variant`.
- Reject virtual (`ALIAS`) column reads in `TTL ... DELETE WHERE` and `TTL ... GROUP BY ... SET` rules (which are not populated in stored merge rows) and reject `TTL ... SET` assignments targeting non-primary `ORDER BY` sorting-key columns that would break merged part sort order.
- Skip NULL rows in `uniqExact` dense group accumulators for `Nullable` unsigned integer, `Date`/`DateTime`, and `UUID` columns (preventing NULLs from being counted as zero values, panicking on constant NULLs, or failing with an internal error), and check `holds_null()` in `argMin`/`argMax` `Float64` block fast path.
- Disable vector, QBit, and full-text candidate scan rewriting inside correlated subqueries (`base_offset > 0`), where outer registers can collide with inner table column indices, and under `NULLS FIRST` or `LIMIT 0` where candidate scans would drop `NaN`/`NULL` winners or issue empty probes.

#### Enforce RBAC authorization before forwarding distributed writes and DML to remote shards

Authorize `INSERT` (both SQL and streaming `FORMAT`), `UPDATE`, `DELETE`, and `CHANGE TABLE` against the session's access policy on the coordinator before dispatching traffic to remote shards, closing an RBAC bypass where inter-node secret sessions could execute unauthorized remote writes or deletions.

#### Fix aggressive `OPTIMIZE TABLE` merge selection when parts age or approach `part_limit`:

- Clamp the age/part-count relaxation target in `Selector::allow` to `MIN_MERGE_RATIO.min(self.merge_ratio)` so aggressive selection (`merge_ratio = 1.0`) is never tightened upward toward `2.0` as parts age or accumulate.
- Keep `Selector::max_parts` at least `2` in the interpolated branch right below `part_limit` so aggressive selection cannot truncate to `1` and stall merges, and use `saturating_add` when summing part sizes.

#### Fix cross-type constant comparison fast paths in block expression evaluation

- Check `literal_type` in `coordinator-expr`'s `compare_const` before taking raw primitive or unpadded byte fast paths, fixing silently wrong results when comparing `Date`/`Date32`/`DateTime`/`DateTime64`/`Time`/`Time64` columns against literals of another temporal type or scale, `Int*`/`Float*` columns against scaled `Decimal`/`DateTime64`/`Time64` literals, `Interval` columns against intervals of a different unit, and `String` columns against `FixedString` literals.
- Guard `dense_f64` and the `case_block` string-label fast path with `view.nulls.is_none()` so nullable buffer views can never drop their null mask.

#### Fix outer/anti `BlockHashJoin` schemaless-child panics and serial unmatched-right EOF handling:

- Require upfront schemas on both children for `Left`, `Right`, `Full`, and `Anti` block hash joins (not only joins with a residual `ON` predicate), so an empty schemaless child falls back to the row hash join instead of panicking in `right_unmatched` or `output`.
- Mark `BlockHashJoin::done` as soon as the serial left input reaches EOF and drain remaining `Right`/`Full` unmatched batches without re-polling `self.left`.

#### Replace unchecked unsafe `bytes_of` in `coordinator-columns` with `bytemuck::bytes_of`

Eliminate an unchecked out-of-bounds pointer read in `buffer::bytes_of` (reachable from public `ColumnView::as_bytes`) by delegating to `bytemuck::bytes_of(&values[row])` with a `bytemuck::NoUninit` bound.

#### Fix correlated `VALUES` subqueries and post-window `array_expand_rows` expression relocation:

- Forward correlation and determinism collectors into `VALUES` compilation in `coordinator-plan`, and stop prepending the outer row in `coordinator-exec`'s `ValuesCursor` so correlated `VALUES` subqueries (including `ORDER BY`, `IN`, and compound `UNION` arms) track dependencies and emit only their own evaluated columns.
- Relocate window-result and expansion column registers inside post-window `PlanNode::Expand` input expressions as well as `Project` expressions, fixing out-of-bounds and mis-indexed columns when expanding arrays derived from window functions or nested `array_expand_rows` calls alongside window functions.

#### Fix race condition when retiring empty per-database container files

Keep `DatabaseHub::databases` write-locked across container removal, handle drop, and file unlinking in `maybe_retire_empty_database`, and verify that no other container handles remain alive before unlinking `<db>-head.cdb` and `<db>-data-N.cdb`. This prevents a concurrent `CREATE DATABASE` with the same name from having its freshly created files unlinked by an earlier drop's retirement callback.

#### Wake mutation waiters if directory sync fails after deferred mutation publication

In `PartSet::publish_replacing`, if `swap_with_notify` settled a mutation with deferred notification (`notify == false`) and the subsequent `sync_dir` returns an error, call `notify_mutations_changed()` before propagating the error so callers blocked in `wait_mutation` cannot hang indefinitely.

#### Fix distributed SELECT aggregate merge and CTE routing bugs

- Resolve `GROUP BY` ordinals and SELECT aliases against the original SELECT list in `coordinator-cluster` so `avg()` column expansion cannot shift `GROUP BY <n>` and ordinal literals are never projected as constant group keys.
- Merge `UInt256`/`Int256` sums and scale `Decimal` partial sums using `decimal_to_f64` when merging distributed `sum()` and `avg()` results.
- Reject distributed `WITH` (CTE) queries with `UnsupportedFeature` instead of returning unmerged per-node results, and recognize recursive CTE self-references and `IN <cte>` in local-only query classification.

#### Track accumulator heap memory across all block aggregate paths and fix NULL handling in DistinctSet::insert_key

- Add `AggState::track_heap` and call it consistently in ungrouped `BlockAggregateCursor::build`, `fold_filtered` (including `step_masked`), `ingest_numeric_block`, `ingest_grouped_block`, `ingest_string_block`, `step_touched_groups`, and `ingest_row` so growing accumulators (`groupArray`, `uniqExact`, etc.) cannot bypass `max_memory_usage` or drift out of sync with `AggState::heap`.
- Recognize `BlockKey::Value(Value::Null)` in `DistinctSet::insert_key` so row-path `DISTINCT` aggregation admits the first `NULL` consistently with the block and merge paths.

#### Fix HTTP Playground runtime blocking, HTTP local INSERT byte accounting, and UTF-8 truncation in node status frames:

- Offload blocking `PlaygroundManager::create` and `PlaygroundManager::close` calls to `tokio::task::spawn_blocking` so spawning or waiting on child processes cannot freeze the single-threaded Tokio HTTP runtime.
- Report the actual streamed byte count from HTTP local `INSERT`s to `NodeCoordinator::note_local_written_bytes` instead of a hardcoded `4096`.
- Truncate `NodeStatusPayload` strings on a UTF-8 character boundary in `push_short_str` so `decode_node_status` never rejects a truncated multi-byte string.

#### Fix full-text and vector similarity index row addressing when realizing indexes on parts with lightweight deletes:

- Pass each kept row's true physical part row address into `IndexWriter::push` instead of incrementing a dense counter that drifted whenever a delete mask skipped rows, preventing wrong-row matches, lost rows, and out-of-block `FORMAT_ERROR` failures in `full_text` and `vector_similarity` indexes.
- Record `first_row` (and optional sparse `row_ids` only when deleted rows leave gaps inside a block) in `vector_index` blocks (`CVI\x03`) and rescore candidates via `LoadedVectorIndex::distance_for_row` instead of assuming `candidate.row - first_row` equals the dense vector ordinal.

#### Write `MergeColumns` multi-part `INSERT` intent files atomically via a staging file + `rename_new`:

- Stage new pending `INSERT` intent files under `tmp_insert_stage_<serial>`, sync them, and atomically `rename_new` to `tmp_insert_transaction_<serial>` instead of creating the live intent file directly, preventing a crash mid-write from leaving a truncated intent that permanently blocks table load with `FORMAT_ERROR`.
- Clean up any leftover `tmp_insert_stage_*` files during `insert_intent::recover`.

#### Fix durable Memory snapshots and interleaved recovery for constrained tables

- Track the highest commit persisted in each table's `memory.bin` (`Persistence::last_commit`) and make `snapshot::copy_tail` walk ordinary frames in a single pass, skipping frames `<= pinned` and copying every frame `> pinned` without expecting group commits to appear in `memory.bin`. This fixes `OPTIMIZE TABLE` and background snapshotting failing on durable constrained tables and prevents skipping concurrent ordinary frames after a pinned group commit.
- Interleave per-table `memory.bin` ordinary frames with `memory_groups.bin` constraint-group frames in strict commit-sequence order during recovery via `recover::TailReader`, preventing `FormatError` reopen failures whenever sparse-block compaction or other ordinary commits interleave with constraint-group commits.

#### Fall back to exact byte reservation when parent server budget rejects speculative batch-ahead

In `MemoryTracker::reserve_ahead`, if the parent server budget rejects a speculative `bytes + ahead` reservation (`BATCH_BYTES`), release the local charge and retry with the exact `bytes` requested instead of failing spuriously with `SERVER_MEMORY_LIMIT_EXCEEDED` while headroom remains.

#### Fix `MergeColumns` part mutation handling for patches, type mismatches, and TTL-expired columns:

- Fall back from lightweight `UPDATE` patching to full column rewrite when a part stores an assigned column under an older type than the mutation's table definition (for example after a killed `MODIFY COLUMN` mutation), preventing `INTERNAL_ERROR` during patch serialization.
- Derive the successor sparse patch directly from the planned column table in `mutate_columns` (and guard self-renames), preventing stale-type or duplicate column entries in patches across `Modify` + `Rename` or overwriting `Rename` sequences.
- Keep TTL-expired columns expired without running `convert_columns` when their type changes in `mutate_columns`, avoiding bogus cast failures on expired `String` defaults and unnecessary empty-file materialization.

#### Track accumulator heap memory in parallel ungrouped aggregation and partial group merges:

- Reserve the initial group state and call `AggState::track_heap` after each step in `aggregate_global_worker` so parallel ungrouped aggregates (such as `uniqExact` or `groupUniqArray`) enforce `max_query_memory`.
- Call `AggState::track_heap` in `merge_group` before releasing the merged worker group's reservation, and settle `merge_held`, preventing accumulator heap growth from disappearing from the memory tracker during parallel merges.
- Also collect scalar subquery references inside `Step::Filter(EvalExpr::InSubquery { subject, .. })`.

#### Fix Playground session/upload isolation, lock contention, and upload path validation:

- Verify ownership inside the lock before removing entries in `PlaygroundManager::close` and `PlaygroundManager::finish_import`, preventing another user from removing a pending upload or creating a TOCTOU window on a live session.
- Drop removed `ConsoleSession` handles outside the `sessions` mutex in `close`, `reap`, and `Drop` so `child.wait()` never stalls concurrent Playground requests.
- Wake the startup password condvar when the PTY reader exits early so failed `ConsoleSession::start` attempts return immediately instead of waiting for the 5-second timeout.
- Store the same suffixed `table_base` in both `ImportTarget` and `UploadedFile` on duplicate upload names, and reject trailing slashes or empty path segments (`//`) in `validate_file_name`.

#### Isolate Playground terminal UTF-8 TextDecoder per WebSocket stream

Allocate a dedicated `TextDecoder` for each WebSocket connection in `shell-terminal.ts` instead of sharing one module-level streaming decoder across tabs and reconnects, preventing partial multi-byte UTF-8 sequences from corrupting output in another terminal tab or after reconnect.

#### Fix `MergeColumns` ranked top-K late materialization and computed-default leading sort columns:

- Pass the `leading` sort column directly into `RankedParts::cursor` -> `open_part_with_leading` instead of calling `open_part_with_leading` a second time after `cursor.parts` was already drained by `open_part`, activating two-stage top-K late materialization so non-leading columns are skipped on granules rejected by the leading threshold.
- Guard `open_part_with_leading` stage splitting when `stages` already has one column or multiple stages, and allow `prepare_granule` to bypass early leading-column filtering when the leading sort column is synthesized by a computed `DEFAULT` expression on an old part instead of failing with `INTERNAL_ERROR`.

#### Bound regex group nesting depth to prevent stack overflow

Cap recursive group nesting in `coordinator_types::Regex` parsing at 256 levels so deeply nested patterns from SQL queries return a clean regex compilation error instead of overflowing the server thread stack.

#### Prevent MinMax skipping index false-negative pruning on `!= NaN`

Treat `ComparisonOp::NotEquals` against a `NaN` bound as matching in `skip_index::Block::compare`, because `compare_key_values` orders `NaN == NaN` as `Ordering::Equal` while SQL evaluates `NaN != NaN` to `true`.

#### Fix sorting-key pruning for FixedString and Enum-vs-String predicates

- Decline cross-type `FixedString` key conversion in `coordinator-plan`'s `exact_key` and `converted_key` so `String` sorting keys (which sort/seek raw unpadded bytes) never prune matching rows on zero-padded `FixedString` predicates (`s = CAST('a' AS FixedString(4))`, `s >= CAST('a' AS FixedString(4))`).
- Decline `Enum8`/`Enum16` range pruning against `String`/`FixedString` literals in `range_key` because Enum sorting keys are ordered by numeric code while SQL compares Enum against String lexicographically by member name.

#### Restore in-flight client history rows if opening internal flush session fails

Move `SqlEngine::open_internal` inside the fallible flush block in `SystemLogService::flush_with_components` so an error cannot early-return while buffered rows remain stuck in `in_flight` and leave `has_pending` permanently true.

## 0.1.8 (2026-12-10)

### Features

#### Scalable multi-node cluster architecture (`<nodes>`, replicas, per-node secrets, `system.nodes`)

Added a modular `coordinator-cluster` crate and object-based `<nodes>` configuration in `config.xml` with no master node, supporting shards, per-shard `<replicas>`, personal per-server `<self><secret>` keys (constant-time SHA-256 verification on incoming `HELLO_FLAG_LOCAL_ONLY` inter-node sessions), configurable `<on_node_error>` (`skip` | `fail`), pluggable `INSERT` placement policies (`most_free` | `fill_local_first`) below `<max_disk_usage_percent>`, automatic `SELECT` read fallback to live replicas when a shard primary is unavailable, parallel DDL/`UPDATE`/`DELETE` broadcast, lazy schema catch-up, streaming formatted `INSERT` over native TCP and HTTP, an extensible versioned `REQUEST_NODE_STATUS` wire payload, and the live `system.nodes` system table.

#### Split storage into per-database `<db>-head.cdb` and `<db>-data-N.cdb` files

Separated each SQL database's metadata, superblocks, checkpoint, and WAL storage into an unbounded `<db>-head.cdb` file and its table data into lazily created rolling `<db>-data-N.cdb` segments (default 1 GiB each). Anchored the process OS lock and global catalog state on `system-head.cdb`, added automatic file cleanup when a dropped database empties, and updated backup/restore and recovery journal routing accordingly.

#### Structured sectioned `config.xml` and fail-closed object-based `users.xml`

Reorganized `config.xml` into clear top-level sections under `<coordinator>` (`<storage>`, `<native>`, `<http>`, `<security>`, `<limits>`, `<cache>`, `<background>`, `<metrics>`, `<client_history>`, `<cluster>`, and unchanged `<logger>`), moved shared `<users_file>` and `<audit_log>` into `<security>`, nested `<playground>` under `<http>` and `<tls>` under `<native>` and `<cluster><nodes><node>`, fixed `<storage><policies>` parsing with object-based `<disk>`, `<volume>`, and `<policy>` entries, and redesigned `users.xml` into object-based `<role><name>` and `<user><name>` entries with `<password_sha256>`, explicit `<admin>true</admin>`, fail-closed default access, `database.*` wildcards, and boolean `<system>`.

## 0.1.7 (2026-12-09)

### Features

#### Add `coordinator-db init` command and missing-config startup hint

Added `coordinator-db init [--path DIRECTORY] [--force]` to write the embedded starter `config.xml` and `users.xml.example` files without overwriting existing files unless `--force` is passed. Also added a startup log hint when `coordinator-db serve` runs on built-in defaults without a `config.xml`, fixed `file()` glob handling when `user_files` has not been created yet, and updated CLI integration tests and documentation.

## 0.1.6 (2026-12-08)

### Fixes

#### Improve documentation components and format Rust sources

Added interactive glossary tooltips, structured parameter fields, and collapsible accordion sections across documentation pages, and formatted Rust source files across the workspace with `rustfmt`.

## 0.1.5 (2026-12-08)

### Fixes

#### Auto-update CHANGELOG.md and clean .changeset on commit

Added a `prepare-release` Lefthook `pre-commit` hook that automatically runs `knope prepare-release` whenever `.changeset/*.md` files are included in a commit, updating `CHANGELOG.md`, bumping the workspace version in `Cargo.toml`, removing the consumed `.md` files from `.changeset/`, and staging all updates into the same commit.

#### Build Linux release binaries against glibc 2.28

Updated the GitHub Actions release workflow to build Linux `x86_64` and `aarch64` release binaries inside `manylinux_2_28` containers and verify that no `GLIBC` symbols newer than `2.28` are linked, fixing `GLIBC_2.39 not found` startup errors on older Linux distributions.

#### Changes

Fix intro

#### Fix atomic deprecation warnings and versionless release archive names

Replaced deprecated `Atomic::fetch_update` calls with `try_update` in `coordinator-storage-mergecolumns` and `coordinator-exec`, and removed the version tag from GitHub release archive filenames so `/releases/latest/download/coordinator-db-<target>.tar.gz` URLs stay stable across releases.

#### Ignore AI agent files and internal knowledge notes

Added AI agent instructions, tool directories/traces, `/knowledge/`, and `/plans/` to `.gitignore`, untracked those files from Git, and updated error code registry references and tests to use `docs/operations/error-codes.mdx`.
