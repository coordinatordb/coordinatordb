# Changelog

## [0.1.45] - 2026-12-30

### Fixed

- **Security, RBAC, Row-Level Security, and Resource Governance (`coordinator-catalog`, `coordinator-plan`, `coordinator-exec`, `coordinator-engine`, `coordinator-sql`, `coordinator-functions`, `coordinator-cli`):**
  - Hardened Row-Level Security enforcement and closed bypass paths:
    - Enforced RLS as a security barrier so error-raising user predicates never execute on hidden rows during `SELECT`, `UPDATE`, `UPDATE ... FROM`, `DELETE`, and `DELETE ... USING`
    - Rejected table and table-function `IN` subqueries inside `ROW POLICY` expressions before binding to prevent recursion and information leakage
    - Blocked non-admin RLS bypass attempts through `RENAME TABLE`, partition DDL (`DROP`/`DETACH`/`ATTACH PARTITION`), `ALTER TABLE` column/schema mutations, materialized views, triggers, `BACKUP`, and `RESTORE`
    - Enforced `UPDATE`/`DELETE` privileges and `SELECT` RLS (including correlated subqueries) across `ON CONFLICT DO UPDATE` and `REPLACE INTO`
    - Fixed inline `base_backup` RBAC checks and prevented symlink traversal escapes during local backup writes and cleanup
  - Strengthened authentication, authorization, and session isolation:
    - Prevented Argon2 verification DoS and admin lockout transitions that would leave zero active administrators
    - Hardened inter-node authorization and restored live `AccessStore` identity/RLS policies after scoped shard execution instead of escalating to node-level bypass
    - Enforced active-account and `SETTINGS PROFILE` constraints across streaming queries, distributed DAG planning, schema inference, and `PREPARE`/`EXECUTE` statements
    - Enforced `EXECUTE` privilege checks on `SHOW CREATE PROCEDURE` and `EXISTS PROCEDURE`
    - Emitted RBAC DDL statements to the replication log without leaking plaintext passwords and redacted secrets even in truncated SQL previews
    - Enforced immediate Playground session revocation and SSRF IP-check parity in `url()` table functions
  - Fixed resource limits, quotas, and settings restoration:
    - Prevented `EXCEPTION WHEN OTHERS` blocks inside stored procedures from swallowing resource-limit errors
    - Fixed `Instant` overflow panics on huge quota `execution_time` limits and query/exchange/transaction timeouts
    - Restored pre-transaction session settings cleanly across `BEGIN`, `SAVEPOINT`, `ROLLBACK`, and failed `COMMIT` with per-request or profile overlays
    - Enforced `max_result_rows` across distributed queries, HTTP/native servers, and search execution, and fixed parallel `max_read_rows` accounting

- **Storage Engines (`ColumnStore`, `MemoryStore`, `VectorStore`), Files, Object Store, and Backups (`coordinator-storage`, `coordinator-storage-columnstore`, `coordinator-storage-memorystore`, `coordinator-storage-vectorstore`, `coordinator-files`, `coordinator-object-store`, `coordinator-engine`, `coordinator-cluster`, `coordinator-cli`):**
  - Fixed `ColumnStore` transactions, scans, codecs, TTL, and recovery:
    - Preserved part schema versions, alter epochs, and `ALIAS` column updates across transactional `ALTER TABLE` and mutations
    - Made `ColumnStore` `min`/`max`/`argMin`/`argMax` extrema respect uncommitted transaction deletes and runtime-filter guards
    - Fixed `NaN` min/max bounds, `FixedString` `PREWHERE` pruning, partition-key base evaluation, `LowCardinality(FixedString)` statistics decoding, and `NullOrder` checks for ranked projections on floats and composites
    - Fixed multi-stream and `LowCardinality` column codecs, rename-chain column lookups, and mutation comment parsing
    - Included unmaterialized parts in BM25 full-text statistics
    - Fixed column-only TTL due detection without an explicit storage clause, pre-expiration TTL expression evaluation, and rejection of column TTL or `TTL GROUP BY SET` on partition key columns
    - Preserved corrupt in-doubt distributed transaction intents during startup recovery instead of silently deleting them
  - Fixed `MemoryStore` durability, constraints, settings, and mutations:
    - Fixed transaction snapshot LSN visibility and replication atomicity
    - Fixed `ALTER TABLE ... MODIFY SETTING` immediate trimming when lowering `min_rows`/`min_bytes` under an active cap, and resolved diamond foreign-key cascade edge cases
    - Fixed virtual/derived column mutations, `OPTIMIZE` and full-text search bugs, foreign-key chain restoration order, and `LowCardinality(FixedString)` column statistics decoding
  - Fixed `VectorStore` indexing, filtering, quantization, and recovery:
    - Hardened quantizer header validation, subnormal span handling without `NaN` codes, and zero-norm exact vector search
    - Fixed payload index filter semantics, index fallback cleanup, `ALTER` schema revision tracking, backup lease handling, and cold recovery
  - Fixed file storage, object store, and backup/restore reliability:
    - Fixed container superblock parity, segment rollback, transaction-log append offsets, recovery journal clock/hardlink invalidation, and disk registry ancestor routing and move intents
    - Fixed object-store multipart parallel uploads, staging/GC safety, and cache invalidation on block-size changes
    - Remapped projection IDs, skipping indexes, and `.marks` generation headers accurately during backup/restore and out-of-order staging adaptation
    - Qualified unqualified foreign-key, materialized-view `TO`, and dictionary source references during local and cluster restores, preserved live role checks, fixed case-sensitive database view topological sorting, and cleaned up pre-existing directories safely on failed CLI restores

- **Distributed Execution, Cluster Coordination, Raft Metastore, and Replication (`coordinator-metastore`, `coordinator-cluster`, `coordinator-replication`, `coordinator-plan`, `coordinator-cli`):**
  - Fixed Raft metastore state, membership, and WAL recovery:
    - Rolled back partial WAL batches safely and switched existing Raft node address updates to `ChangeMembers::SetNodes`
    - Fixed canonical catalog object keying/ordering, preserved separate `session_db` metadata on replicated DDL, and prevented `DROP DATABASE` from removing global SQL functions
    - Added distributed transaction backpressure bounds and fixed shard liveness checks during failover
  - Fixed distributed transactions, DAG execution, routing, and search:
    - Marked local DTX state dirty on streamed local writes, isolated HTTP DTX sessions and insert aborts, and deferred in-doubt participant reconciliation until metastore decisions arrive
    - Aborted remote DAG waves immediately on local stage errors, reconciled DAG channel placements, and pre-planned/rewrote join-key scalar subqueries into per-stage `ExchangeScan` inboxes
    - Expanded cluster router AST coverage (explicitly rejecting unsupported multi-shard `CALL`/`DO`), fixed merge handling of `NaN` maxima and distinct keys, and hardened unsorted gather validation and failure states
    - Fixed cluster pushdown hex decoding, typed literals, two-phase distributed search over generated columns, search deadlines, and BM25 statistics aggregation
    - Fixed case-sensitive database connection pooling in cluster transport and object-cluster archive handling
  - Fixed streaming replication and bootstrap parity:
    - Added bootstrap fencing and LSN reset on replica initialization, reset ACK epochs on promotion, fixed `WAIT ALL` acknowledgment handling, purged stale replication segments on promotion, and filtered `MemoryStore` group tables properly in replication hooks
    - Aligned bootstrap catalog export for materialized views, table functions, and idempotent user-defined functions

- **Query Planner, Executor, Joins, Windows, Aggregates, and Parallel Execution (`coordinator-plan`, `coordinator-exec`, `coordinator-expr`, `coordinator-memory`):**
  - Fixed planner optimization, binding, and scope rules:
    - Fixed CBO semi/anti join column statistics and type propagation, right-semi and dictionary-`NaN` runtime filters, and storage runtime-filter promotion reservations
    - Fixed access-path exact/converted key checks, omitted scans referencing discarded subqueries in `EXPLAIN`, checked expression infallibility before folding projections into aggregates, and enforced `input()` batch composability
    - Fixed coalesced `USING`/`NATURAL` join scope components, shared-set scan partition filters, `UDTF`/prepared argument access checks, and owning-database scope resolution in triggers
  - Fixed join, window, CTE, set-operation, and sort operators:
    - Preserved required join columns for ordered aggregates, correlated subqueries, and projected `ORDER BY` expressions
    - Fixed nullable computed keys in `ASOF` and direct-probe joins, join aggregate fast paths (`ORDER BY`, nullable keys, range suffix sums), membership join schema/DAG layout, co-occurrence `u64::MAX` dense spans, retention interval/cast guards, and row-join/expand deadline and reservation release checks
    - Fixed window constant offsets, constant-column fast paths, exact `Int64` `RANGE` bounds, `RANGE` count block fallback, fast-path memory/deadline accounting, `lag_filter_agg` and `ntile_agg` memory/cancellation/repeatable-scan guards, sorted-rows partition equality, projected window panics, and top-N float ordering
    - Fixed `WITH FILL` infinite loops on non-finite floats and nullable keys, `CTE` block fallback and reusable guards, `UNION ALL` ordered collapse, disjoint `BETWEEN` pruning, and column-sort memory/cancellation checks
  - Fixed aggregation, parallel execution, and memory accounting:
    - Preserved collation and scan order in parallel `DISTINCT` aggregates, external aggregation over collated `FixedString` keys, compound block sort keys, and `TupleGroups` / `short_strings` / `HAVING` parallel paths
    - Fixed `dense_merge` unmatched-first sentinels, filtered group-ID type checks, shared quantile plan determinism, zero-argument group aggregate stepping, `TextIntPair` signed-float `LowCardinality` output, `statement` root row-count cache invalidation, and `MemoryTracker` overflow/rejected-peak accounting

- **SQL Parser, Catalog, Types, Functions, File Formats, Arrow, Output, and CLI (`coordinator-sql`, `coordinator-catalog`, `coordinator-types`, `coordinator-columns`, `coordinator-functions`, `coordinator-fileformat`, `coordinator-arrow`, `coordinator-blocks`, `coordinator-output`, `coordinator-engine`, `coordinator-cli`):**
  - Fixed SQL syntax, formatting, rewriting, and catalog metadata:
    - Fixed trigger body semicolons/collations/prefixes, `FORMAT` clauses, `SHOW DICTIONARY`, dollar-quote delimiter boundaries, `ALTER` settings formatting, `FOR ... REVERSE` procedure loops, contextual keywords in procedure formatting, parenthesized CTE compound queries, and database rewriting for `ALTER`, sequences, dictionaries, triggers, and `USE` in procedure blocks
    - Fixed `UInt64` descending sequences and identity column types, transactional catalog renames and conflict checks, `ALTER` codec validation on nested types, materialized-view CTE scoping, foreign-key binding against temporary tables, and index table-qualifier renames
    - Added `system` database DDL/action guards, case-insensitive system log table matching, `async_insert` materialized-view trigger/metrics/replication-fence fixes, and materialized-view refresh stale-UUID/schedule-offset fixes
  - Fixed data types, columns, and built-in functions:
    - Fixed `DataType` print roundtrips, `Decimal` conversion from `Float32` (`W256` overflow), `IPv6` triple-colon/extra-group parsing, `JSON` typed paths under hyphenated siblings, `Variant` decimal/timestamp overflow fallback, regex ungreedy/named groups/`find_full`, `TZif` year-boundary/POSIX ordering, pre-epoch `DateTime64` calendar arithmetic, `DD-Mon-YYYY` parsing, `Dynamic`/`Variant` query parameters, `JSON` subcolumns, and wide-number/wrapper truthiness
    - Fixed `coordinator-columns` null-safe typed accessors, native nested memory accounting, stream/wire OOM guards, and `QBit` approximate prefix consistency
    - Fixed scalar and aggregate functions:
      - `abs(Decimal32::MIN)` overflow wrap
      - `array` membership and intersect exact casts
      - `hash`, `uniq`, `topK`, `mapSubtract`, and `arrayFirstOrNull` on native bytes, wrapped, and time types
      - `date_diff`, `age`, hour bucketing, negative-epoch parsing, and `FixedString` timezone padding
      - `st_geom_from_wkt` and `st_geom_from_geojson` `FixedString` NUL padding and strict plain-`String` NUL rejection
      - Event aggregate time units and fractional bounds
      - `float_distinct` grid merges, `insert_at`, and bitwise scalar functions
      - `greatest`/`least` exact `UInt64`/`Int64` and wide-integer `Decimal` handling
      - `json_set` no-op and duplicate key handling
      - Membership checks with `NULL` subjects and collations
      - `regr_count`/`r2` and single-row `covar`/`corr` `NaN` behavior
      - Rounding `Bool` value invariants and `Int256`/`UInt256` sequence arguments
      - String block `Float16`, `right`, `upper`, and `lower` edge cases
      - `sumMap` `Decimal` overflow panics, `sum` `Decimal` `i128` run stepping, and `uniqExact` narrow/dense integer state
    - Fixed `file()` unnecessary directory scans, single-file TAR schema inference in `archive`, and `object_storage` archive caching and mixed paths
  - Fixed file formats, Arrow, block framing, output, and CLI UX:
    - Fixed `ZIP` central-directory scanning, `MessagePack` float/schema inference, `NPY` Fortran-order memory reservation leaks, `Protobuf` generated map defaults/nulls, `CSV`/`Values` heredoc comments/quotes and binary header/tuple/JSON inference, nested glob braces and `XLSX` `LowCardinality`, and `type_codec`/`value_codec` validation for JSON, nested types, and zero-sized maps
    - Fixed Arrow timestamp/decimal/nested wide-integer schemas and protocol set memory accounting, `coordinator-blocks` chain OOM guards, `coordinator-output` batch headers and chart tick overflows, `block_eval` JSON template validation, daemon process-group cleanup, tab completion preserving active transactions, and client recovery after oversized inserts/imports

## [0.1.44] - 2026-12-28

### Added

- **`ColumnStore` merge modes (`replace` and `sum`), `SELECT ... FINAL`, and `read_merged_final` (`coordinator-sql`, `coordinator-catalog`, `coordinator-storage`, `coordinator-storage-columnstore`, `coordinator-plan`, `coordinator-exec`, `coordinator-engine`, `coordinator-cluster`, `coordinator-cli`, `coordinator`):**
  - Added four immutable `ColumnStore` table settings (fixed at `CREATE TABLE`, enforced readonly on `ALTER TABLE ... MODIFY SETTING`, and protected against column `DROP`, `RENAME`, or incompatible `MODIFY`):
    - `merge_mode` (`'standard'`, `'replace'`, or `'sum'`, default `'standard'`; canonicalized to lowercase in `SHOW CREATE TABLE`)
    - `merge_version_column` (optional version column for `merge_mode = 'replace'`; higher version wins with `NULL` sorting below non-`NULL` and newer rows breaking ties)
    - `merge_delete_column` (optional integer or `Bool` soft-delete flag column for `merge_mode = 'replace'`)
    - `merge_sum_columns` (optional comma-separated list of summed numeric or `Decimal` columns for `merge_mode = 'sum'`; when omitted, sums all stored numeric and `Decimal` columns outside the sorting key and partition key)
  - Added shared O(1)-memory streaming key-group folding (`MergeFolder`) across background merges, `OPTIMIZE TABLE ... FINAL` (including single-part duplicate compaction), and on-demand `FinalMergeCursor` scans:
    - Preserves winning soft-delete tombstones across all partial merges (and exempts retained tombstones from TTL deletion), dropping them strictly during `FINAL` reads and full-partition merges covering every active part in the partition
    - Sums consecutive equal-key rows in `sum` mode with `NULL + x = x`, `NULL + NULL = NULL`, wrapping integer addition at the declared bit width, IEEE-754 float addition, checked `Decimal` addition (`DECIMAL_OVERFLOW`), latest-row-wins for non-key non-sum columns, and preservation of zero-sum rows
    - Preserves MVCC snapshot part recency ordering so uncommitted staged transaction parts fold as newest during `FINAL` reads
  - Added contextual `FINAL` table modifier syntax in `FROM` and `JOIN` (compatible with aliases and `SAMPLE` in any order, canonicalized in SQL formatting and CLI tab completion, zero-overhead no-op on `standard` `ColumnStore` tables, and returning `UNSUPPORTED_FEATURE` on engines without `Capability::FinalRead`, views, CTEs, subqueries, table functions, and system tables)
  - Added the `read_merged_final` query setting (boolean `0`/`1`, default `0`) to apply `FINAL` folding automatically to all active `replace`/`sum` `ColumnStore` tables in `SELECT` queries (including views, CTEs, and distributed cluster queries via `DagPlanConfig` bit 3 and remote scan `FINAL` pushdown) without affecting row-addressed `UPDATE`, `DELETE`, or `MERGE` statements
  - Added planner and executor soundness guards for `FINAL` scans:
    - Bypasses pre-fold metadata `count()` and `min`/`max` extrema fast paths, ordered and aggregate projections, `RankedScan`, and `Weighted` join raw-scan bypasses
    - Restricts `PREWHERE`, `stage_filter`, skipping-index pruning, inline filter hints, and `RuntimeFilter` pushdown to sorting-key and partition-key columns while keeping non-key predicates and `ALIAS` expressions post-fold
    - Mixes `final_merge` into distributed DAG plan fingerprints and surfaces `(FINAL)` / `final` tags in `EXPLAIN` and `EXPLAIN ANALYZE`

## [0.1.43] - 2026-12-27

### Added

- **Row-Level Security (`ROW POLICY`), Settings Profiles (`SETTINGS PROFILE`), and Resource Quotas (`QUOTA`) for SQL RBAC Wave 2 (`coordinator-types`, `coordinator-sql`, `coordinator-catalog`, `coordinator-plan`, `coordinator-exec`, `coordinator-engine`, `coordinator-system`, `coordinator-cluster`, `coordinator-cli`, `coordinator`):**
  - Added live SQL statements with canonical formatting, CLI tab completion, `ACCESS`-privilege authorization, atomic `access/access.bin` persistence, and linearizable Raft metastore cluster replication:
    - `CREATE ROW POLICY [IF NOT EXISTS] name ON [db.]table [AS PERMISSIVE | RESTRICTIVE] [FOR ALL | SELECT | INSERT | UPDATE | DELETE] [USING (expr)] [WITH CHECK (expr)] [TO ... [EXCEPT ...] | TO NONE]`
    - `ALTER ROW POLICY [IF EXISTS] name ON [db.]table [RENAME TO new_name] [AS ...] [FOR ...] [USING (expr) | NONE] [WITH CHECK (expr) | NONE] [TO ... | TO NONE]`
    - `DROP ROW POLICY [IF EXISTS] name ON [db.]table`
    - `CREATE SETTINGS PROFILE [IF NOT EXISTS] name [SETTINGS ...] [INHERIT ...] [TO ...]`
    - `ALTER SETTINGS PROFILE [IF EXISTS] name [RENAME TO new_name] [SETTINGS ... | NONE] [INHERIT ... | NONE] [TO ... | TO NONE]`
    - `DROP SETTINGS PROFILE [IF EXISTS] name`
    - `CREATE QUOTA [IF NOT EXISTS] name [KEYED BY NONE | USER_NAME | CLIENT_KEY] [FOR [RANDOMIZED] INTERVAL count unit { MAX ... | NO LIMITS | TRACKING ONLY }, ...] [TO ...]`
    - `ALTER QUOTA [IF EXISTS] name [RENAME TO new_name] [KEYED BY ...] [FOR ...] [TO ... | TO NONE]`
    - `DROP QUOTA [IF EXISTS] name`
    - `SHOW ROW POLICIES [ON [db.]table]`
    - `SHOW CREATE ROW POLICY name ON [db.]table`
    - `SHOW SETTINGS PROFILES`
    - `SHOW CREATE SETTINGS PROFILE name`
    - `SHOW QUOTAS`
    - `SHOW CREATE QUOTA name`
    - `SHOW QUOTA [CURRENT]` (bypasses quota throttling so throttled users can inspect their active limits and reset timestamps)
  - Added fail-closed Row-Level Security enforcement across `SELECT` (including views, CTEs, subqueries, and outer joins), `INSERT` (bypassing `async_insert` buffering whenever RLS is active), `UPDATE`, `ON CONFLICT`, `DELETE`, and `MERGE INTO` (and blocking bypassing `TRUNCATE TABLE` and `ALTER TABLE ... UPDATE|DELETE` mutations while policies apply), combining `(p_1 OR p_2 ...) AND r_1 AND r_2 ...` with `USING` fallback for `WITH CHECK`, dynamic `current_user()` / `current_roles()` / `SET ROLE` evaluation, and `ADMIN` bypass
  - Added `SETTINGS PROFILE` default resolution and strict constraint tightening (`MIN`, `MAX`, `READONLY`, `WRITABLE`) across acyclic `INHERIT` hierarchies, multiple assigned profiles, `SET`, HTTP/native request parameters, and statement `SETTINGS`, rejecting `0` (unlimited) on `max_*` settings when `MAX > 0`, cascading renames to child profiles, and guarding inherited parents with `DEPENDENT_OBJECTS_EXIST`
  - Added three resource-governance query settings:
    - `max_read_rows` (integer `>= 0`, default `0`; caps physical source rows read per statement)
    - `max_result_rows` (integer `>= 0`, default `0`; caps result rows emitted per statement)
    - `max_concurrent_queries` (integer `>= 0`, default `0`; caps simultaneous queries per authenticated username with RAII slot release on completion, error, cancel, or stream drop)
  - Added time-windowed `QUOTA` accounting (`QuotaTracker`, bounded to 16,384 active buckets) with pre-query validation, live mid-query budget enforcement, and generation-tracked bucket invalidation across replicated nodes:
    - Tracked metrics:
      - `queries`
      - `errors`
      - `result_rows`
      - `read_rows`
      - `execution_time`
    - Interval modes and keying:
      - `MAX`
      - `NO LIMITS`
      - `TRACKING ONLY`
      - `RANDOMIZED INTERVAL`
      - `KEYED BY NONE`
      - `KEYED BY USER_NAME`
      - `KEYED BY CLIENT_KEY`
  - Added four row-scoped RBAC virtual system tables (bringing the total to 34 virtual system tables):
    - `system.row_policies`
    - `system.settings_profiles`
    - `system.quotas`
    - `system.quota_usage`
  - Extended native wire protocol to `PROTOCOL_VERSION = 23` with `REQUEST_SHARD_QUERY` (`56`), `REQUEST_SHARD_QUERY_STREAM` (`57`), `REQUEST_SHARD_INSERT` (`58`), and end-user `ExecutionIdentity` (`user`, `active_roles`, `access_version`) propagation across inter-shard query, streaming insert, DAG stage, 2PC transaction, and search scatter RPCs so remote shards enforce identical row policies and settings profiles
  - Mapped HTTP error statuses for governance rejections (`403 Forbidden` for `ROW_POLICY_VIOLATION` and `SETTING_CONSTRAINT_VIOLATION`; `429 Too Many Requests` for `QUOTA_EXCEEDED` and `TOO_MANY_CONCURRENT_QUERIES`)
  - Added 12 new error codes (and expanded `SETTING_CONSTRAINT_VIOLATION` `1094` and `INVALID_ACCESS_OPERATION` `1142` for Wave 2 validation):
    - `ROW_POLICY_ALREADY_EXISTS` (`1143`)
    - `UNKNOWN_ROW_POLICY` (`1144`)
    - `SETTINGS_PROFILE_ALREADY_EXISTS` (`1145`)
    - `UNKNOWN_SETTINGS_PROFILE` (`1146`)
    - `SETTINGS_PROFILE_CYCLE` (`1147`)
    - `QUOTA_ALREADY_EXISTS` (`1148`)
    - `UNKNOWN_QUOTA` (`1149`)
    - `ROW_POLICY_VIOLATION` (`4007`)
    - `QUOTA_EXCEEDED` (`6012`)
    - `TOO_MANY_CONCURRENT_QUERIES` (`6013`)
    - `READ_ROWS_LIMIT_EXCEEDED` (`6014`)
    - `RESULT_ROWS_LIMIT_EXCEEDED` (`6015`)

## [0.1.42] - 2026-12-27

### Changed

- **Unified `*Store` table engine names (`coordinator-storage-columnstore`, `coordinator-storage-memorystore`, `coordinator-engine`, `coordinator-replication`, `coordinator-cli`, `coordinator-catalog`, `coordinator-functions`, `docs`):**
  - Renamed the built-in table engines to match `VectorStore` across SQL DDL, `system.table_catalog`, `SHOW CREATE TABLE`, replication entries, CLI help, benchmarks, and documentation (no legacy aliases):
    - `MergeColumns` → `ColumnStore` (default engine for persistent tables; crate `coordinator-storage-columnstore`)
    - `Memory` → `MemoryStore` (default engine for `TEMPORARY` tables; crate `coordinator-storage-memorystore`)

## [0.1.41] - 2026-12-27

### Added

- **Core SQL functions, SQL `EXTRACT` syntax, and table-function expansion (`coordinator-sql`, `coordinator-plan`, `coordinator-functions`, `coordinator-types`):**
  - Added regular-expression and string scalar functions:
    - `regex_replace(text, pattern, replacement[, flags])` (with case-insensitive alias `regexp_replace`), supporting flags (`g`, `1`, `i`, `c`, `m`, `s`), capture-group backreferences (`\0`–`\9`, `$0`–`$9`, `${N}`), escaped literals (`\\`, `$$`), and dynamic column patterns
    - `split_part(str, sep, n)` with positive and negative 1-based field indices
  - Added date and time scalar functions and standard SQL syntax:
    - `date_trunc(unit, dt[, tz])` across sub-second through millennium units with vectorized UTC fast paths for `second`, `minute`, `hour`, and `day`
    - `date_part(field, dt[, tz])` (with case-insensitive alias `extract(field, dt[, tz])`) covering calendar, ISO week/weekday, sub-second, timezone offset, and `epoch` fields
    - `EXTRACT(field FROM expr)` SQL syntax desugaring to `date_part`
    - `parse_datetime(str, fmt[, tz])` (with case-insensitive alias `strptime`) for explicit format-driven parsing into `DateTime64(6)`
    - `parse_datetime_or_null(str, fmt[, tz])` returning `NULL` on parse failures
  - Added boolean and JSON aggregate functions:
    - `bool_and(x)` (with SQL-standard alias `every`)
    - `bool_or(x)`
    - `json_agg(x)` preserving SQL `NULL` elements as JSON `null`
    - `json_object_agg(k, v)` preserving SQL `NULL` values as JSON `null` and deduplicating keys in insertion order
  - Added JSON construction and mutation scalar functions:
    - `json_build_object([k1, v1, ...])` (with case-insensitive alias `json_object`)
    - `json_build_array([v1, ...])` (with case-insensitive alias `json_array`)
    - `json_set(doc, path, value[, ...])` accepting JSONPath strings and `Array(String)` paths
    - `json_remove(doc, path[, ...])` accepting JSONPath strings and `Array(String)` paths
  - Added array and JSON expansion table functions and table-function column aliases:
    - `unnest(arr1[, arr2, ...])` for single- and multi-array row expansion (padding shorter arrays with `NULL`)
    - `json_each(doc)` expanding JSON objects into `(key String, value String)` rows
    - `json_array_elements(doc)` expanding JSON arrays into `(value String)` rows
    - `AS alias(c1, c2, ...)` explicit column aliases on regular and `LATERAL` table functions (including UDTFs)
- **Distributed hybrid search across shards (`coordinator-types`, `coordinator-storage`, `coordinator-storage-vectorstore`, `coordinator-storage-mergecolumns`, `coordinator-storage-memory`, `coordinator-plan`, `coordinator-exec`, `coordinator-engine`, `coordinator`, `coordinator-cluster`, `coordinator-cli`):**
  - Added dedicated cluster search routing (`RoutePlan::SelectSearch` and `RoutePlan::ExplainSearchDistributed`) with explicit `DistributedSearchState` execution across `VectorStore`, `MergeColumns`, and `Memory` shards for:
    - Single-table vector Top-K (`l2_distance`, `cosine_distance`, `dot_product`, and QBit `*_transposed` functions with `PREWHERE`/`WHERE`, `OFFSET`, and tie-breakers)
    - Single-table full-text BM25 Top-K (`bm25(...)`)
    - Multi-branch CTE hybrid search with mathematically exact global 1-based Reciprocal Rank Fusion (`rrf_score(...)`, custom `rank_constant`, optional branch weights, and 2+ signal branches) computed on the coordinator rather than using skewed per-shard local ranks
    - Scalar weighted hybrid scoring expressions combining `bm25(...)` and vector distance functions
    - Automatic safe fallback to standard scatter-merge or multi-stage distributed DAG execution for unsupported query shapes
  - Added optional two-step cluster-wide BM25 IDF and average document length aggregation (`bm25_global_idf = 1`) with zero overhead at the default (`0`):
    - Engine-neutral `Bm25TermStats` and `Bm25GlobalStats` contracts plus `StorageTable::bm25_term_stats` across `VectorStore` (`GlobalBm25StatsProvider` over Tantivy `Bm25StatisticsProvider`), `MergeColumns`, and `Memory`
    - Automatic replica failover during statistics collection and empty-corpus short-circuiting
  - Added two-phase late payload materialization (`distributed_search_two_phase = 1`) for search queries projecting heavy columns (`String`, `Array`, `JSON`, `Map`, `Tuple`, `Variant`, `Dynamic`, `QBit`, `Geo`, `FixedString` > 64 bytes, or wide projections):
    - Phase 1 pins a read-only `PinnedTableSnapshot` in a bounded server-side `SearchSnapshotLeaseRegistry` (up to 256 active leases per node, TTL clamped to 1–30 seconds) and transfers compact keys, scores, and `_row_locator` (`UInt128`) values
    - Phase 2 batch-fetches payload columns strictly for final `LIMIT` winners via `FetchByLocator`, releases unused leases via RAII `SearchLeaseGuard`, and transparently falls back once to single-phase execution if a snapshot lease expires or a shard fails
  - Added three query settings (and forwarded them alongside `hnsw_candidate_list_size_for_search`, `vector_search_index_fetch_multiplier`, `max_limit_for_vector_search_queries`, and `vector_search_filter_strategy` to shards):
    - `distributed_search_oversample` (integer `1`–`64`, default `2`)
    - `bm25_global_idf` (boolean `0`/`1`, default `0`)
    - `distributed_search_two_phase` (boolean `0`/`1`, default `1`)
  - Extended native wire protocol to `PROTOCOL_VERSION = 22` with `Float64` wire settings encoding and four inter-shard search RPCs (`HELLO_FLAG_LOCAL_ONLY` required):
    - `REQUEST_SEARCH_TERM_STATS` (`52`)
    - `REQUEST_SEARCH_SCATTER` (`53`)
    - `REQUEST_FETCH_BY_LOCATOR` (`54`)
    - `REQUEST_SEARCH_RELEASE_SNAPSHOT` (`55`)
  - Extended distributed `EXPLAIN` and `EXPLAIN ANALYZE` (`TREE`, `TEXT`, and `JSON`) with dedicated `distributed_search` plans and runtime search metrics:
    - `search_candidates`
    - `search_stage_ms` (`stats_ms`, `scatter_ms`, `merge_ms`, `fetch_ms`)
    - `two_phase_fetch`
    - `two_phase_fallback`
    - `bm25_global_idf`
    - `oversample`
  - Added error code `SEARCH_SNAPSHOT_EXPIRED` (`5014`) for expired or evicted server-side search snapshot leases
- **Host and port CLI flags (`coordinator-cli`):**
  - Added `-h` / `--host HOST` and `-p` / `--port PORT` across server, probe, and client commands:
    - `coordinatordb serve` and `coordinatordb start` (override `<native><host>` and/or `<native><port>` independently without replacing the other field from `config.xml`; port `0` selects an ephemeral port; mutually exclusive with `--addr`)
    - `coordinatordb client` and batch query mode (`coordinatordb -h HOST -p PORT [--query SQL]`; port `1`–`65535`; mutually exclusive with `CONNECTION_STRING`)
    - `coordinatordb ping` (overrides HTTP `/ping` or `--tcp` probe host and port; mutually exclusive with `--url`, `--addr`, and `--config`)

### Changed

- **CLI help flag (`coordinator-cli`):**
  - Moved the short usage help flag from `-h` to `-?` (`--help` and running `coordinatordb` with no arguments remain unchanged) so `-h` is dedicated to `--host`

### Fixed

- **Multi-segment local BM25 consistency and fallback DAG search pushdown (`coordinator-storage-vectorstore`, `coordinator-plan`):**
  - Aggregated local BM25 corpus statistics across all active segments of a `VectorStore` snapshot so multi-segment single-node BM25 scores are consistent across segments
  - Preserved shard-local `Limit -> Sort -> SortingKeyScan` pushdown for non-root vector, full-text, and QBit subplans inside multi-stage distributed DAG queries (such as hybrid CTEs joined with another table)

## [0.1.40] - 2026-12-27

### Added

- **Declarative first-boot administrator bootstrap (`coordinator-cli/src/bootstrap.rs`):**
  - Added environment-variable administrator bootstrap for standalone servers and embedded Raft metastore clusters (runs once when zero SQL users exist, ignores variables safely once any user is created, trims trailing `\r`/`\n` from secret files, and never logs passwords):
    - `COORDINATORDB_ADMIN_USER` (optional, defaults to `admin`)
    - `COORDINATORDB_ADMIN_PASSWORD`
    - `COORDINATORDB_ADMIN_PASSWORD_FILE` (mutually exclusive with `COORDINATORDB_ADMIN_PASSWORD`)

### Removed

- **Static `users.xml` authentication and configuration layer (`coordinator-types`, `coordinator-catalog`, `coordinator-engine`, `coordinator-system`, `coordinator-metastore`, `coordinator-cli`):**
  - Removed static XML RBAC configuration completely in favor of live SQL RBAC and environment-variable first-boot admin bootstrap:
    - `users.xml` file loading, `StaticAccessLayer`, and SHA-256 static credential verification
    - `<security><users_file>` configuration element in `config.xml`
    - `users.xml.example` template generation in `coordinatordb init`
    - `READ_ONLY_ACCESS_ENTITY` (`1141`) error code
    - Redundant `source` column from `system.users`, `system.roles`, `system.role_grants`, and `system.grants`

## [0.1.39] - 2026-12-27

### Added

- **Dynamic SQL Role-Based Access Control (SQL RBAC) across single nodes and distributed clusters (`coordinator-types`, `coordinator-sql`, `coordinator-catalog`, `coordinator-plan`, `coordinator-system`, `coordinator-expr`, `coordinator-functions`, `coordinator-exec`, `coordinator-engine`, `coordinator`, `coordinator-metastore`, `coordinator-cluster`, `coordinator-cli`):**
  - Added context-sensitive SQL RBAC statements with canonical formatting and automatic `WITH PASSWORD` / `WITH PASSWORD HASH` secret redaction in `system.query_log`, `system.running_queries`, `system.client_history`, audit logs, and error logs:
    - `CREATE USER [IF NOT EXISTS] name [WITH PASSWORD '...' | WITH PASSWORD HASH '...'] [VALID UNTIL '...'] [ENABLE | DISABLE] [ADMIN]`
    - `ALTER USER name | CURRENT_USER [WITH PASSWORD ... | WITH PASSWORD HASH ...] [VALID UNTIL '...' | NONE] [ENABLE | DISABLE] [ADMIN | NOADMIN] [RENAME TO new_name]`
    - `DROP USER [IF EXISTS] name`
    - `CREATE ROLE [IF NOT EXISTS] name`
    - `ALTER ROLE name RENAME TO new_name`
    - `DROP ROLE [IF EXISTS] name`
    - `GRANT priv [, ...] | ALL [PRIVILEGES] ON [TABLE | DICTIONARY | PROCEDURE] (*.* | db.* | db.obj) TO grantee [, ...] [WITH GRANT OPTION]`
    - `GRANT role [, ...] TO grantee [, ...] [WITH ADMIN OPTION]`
    - `REVOKE [GRANT OPTION FOR] priv [, ...] | ALL [PRIVILEGES] ON [TABLE | DICTIONARY | PROCEDURE] (*.* | db.* | db.obj) FROM grantee [, ...]`
    - `REVOKE [ADMIN OPTION FOR] role [, ...] FROM grantee [, ...]`
    - `SET ROLE ALL | DEFAULT | NONE | role1 [, role2, ...]`
    - `SHOW USERS`
    - `SHOW ROLES`
    - `SHOW GRANTS [FOR name | CURRENT_USER]`
    - `SHOW CREATE USER name`
    - `SHOW CREATE ROLE name`
  - Added `AccessStore` (`coordinator-catalog/src/access/`) with crash-safe atomic `access/access.bin` persistence (`CDBACCESS1` + CRC32C), salted `Argon2id` password hashing (`v=19`, `m=19456 KiB`, `t=2`, `p=1`), constant-time verification without user-enumeration timing leaks, acyclic role inheritance, self-service password rotation (`ALTER USER CURRENT_USER WITH PASSWORD`), and anti-lockout protection
  - Added live authentication across native TCP, HTTP, Playground, and Prometheus `/metrics` without restarting `coordinatordb serve`, plus linearizable Raft metastore replication (`MetaCommand::ApplyAccessChange`, `MetastoreState::{access_state, access_version}`) using pre-hashed `Argon2id` mutations (zero plaintext passwords on the wire, in Raft WAL, or in snapshots) and automatic one-shot metastore catch-up on cross-node login
  - Added `Privilege::Access`, the `current_roles()` scalar function, and four virtual system tables with per-user row visibility filtering:
    - `system.users`
    - `system.roles`
    - `system.role_grants`
    - `system.grants`
  - Added 7 new error codes:
    - `USER_ALREADY_EXISTS` (`1136`)
    - `UNKNOWN_USER` (`1137`)
    - `ROLE_ALREADY_EXISTS` (`1138`)
    - `UNKNOWN_ROLE` (`1139`)
    - `ROLE_CYCLE` (`1140`)
    - `INVALID_ACCESS_OPERATION` (`1142`)
    - `ACCOUNT_DISABLED` (`5013`)

### Changed

- **Unified RBAC `ALTER` privilege naming (`coordinator-types`, `coordinator-plan`, `coordinator-engine`):**
  - Renamed RBAC privilege `Privilege::Change` to `Privilege::Alter`

### Fixed

- **Lossy SQL tokenization telemetry isolation (`coordinator-sql`):**
  - Prevented `tokenize_lossy` (used by secret redaction and editor highlighting) from recording spurious `SYNTAX_ERROR` entries in `system.errors` when scanning non-SQL log lines or partial input

## [0.1.38] - 2026-12-26

### Changed

- **Standard SQL `ALTER TABLE` and `ALTER SEQUENCE` syntax (`coordinator-sql`, `coordinator-plan`, `coordinator-catalog`, `coordinator-engine`, `coordinator-cluster`, `coordinator-cli`, `coordinator-metastore`, `coordinator-storage*`, `coordinator-system`):**
  - Replaced `CHANGE TABLE` and `CHANGE SEQUENCE` with standard SQL DDL syntax and removed the legacy keywords without keeping aliases:
    - `ALTER TABLE` for all table schema, column, index, projection, constraint, partition, TTL, setting, trigger, and mutation statements
    - `ALTER SEQUENCE` for sequence increment, bounds, and restart updates
  - Reserved `ALTER` as a SQL keyword and removed `CHANGE` from the keyword table so `change` can now be used as an unquoted identifier
  - Updated canonical query classification (`query_kind` in `system.query_log`, `system.processes`, and metrics) to report `"Alter"` instead of `"Change"`
  - Updated CLI help (`\help alter table`) and documentation to use `ALTER TABLE` and `ALTER SEQUENCE`
- **Faster top-N window and ranked scans (`coordinator-blocks`, `coordinator-columns`, `coordinator-storage-mergecolumns`, `coordinator-exec`):**
  - Added batched `read_progression_indices` decoding in `coordinator-blocks` and widened sparse progression reading in `MergeColumns` (`kept <= rows / 8`) to avoid full-granule decompression of secondary sort columns
  - Extended Stage-0 encoded pushdown (`try_eval_encoded_prewhere`) to combine `RankSelection` thresholds with `PREWHERE` directly over repeating string cycles, `StringPacked::Dict` blocks, and `RLE` streams before sparse materialization
  - Added direct `Column::filter_string_cycles` filtering without intermediate `Vec<bool>` allocations
  - Extended zero-allocation `RankedLimit` scanning (`block_numeric_native`) to `RowSelection::Indices` and short binary `String` leading keys, made `SharedLeadingCutoff` updates lazy once a cutoff is established, and added early `k1` tuple-cutoff pruning before reading `k2`

### Fixed

- **Protobuf schema directory confinement through OS symlinks (`coordinator-fileformat`):**
  - Allowed `protobuf_schema_directory` paths that reach `user_files` through OS-level symlink ancestors (such as `/var` -> `/private/var` on macOS) while still rejecting missing or escaping paths with `ACCESS_DENIED` without probing outside host directories

## [0.1.37] - 2026-12-26

### Changed

- **CI, release pipeline, and build reproducibility hardening:**
  - Aligned Node.js (`24`) and Rust (`1.98.1`) versions across `Dockerfile`, `rust-toolchain.toml`, `.github/workflows/ci.yml`, and `.github/workflows/release.yml`
  - Added a dedicated `playground` build job to `.github/workflows/release.yml` and enforced `--locked` Cargo builds so every release binary bundles freshly built Playground assets with locked dependencies
  - Pinned all GitHub Actions in `.github/workflows/ci.yml` and `.github/workflows/release.yml` to full 40-character commit SHAs and configured weekly Dependabot updates in `.github/dependabot.yml` across GitHub Actions, Cargo, npm, and Docker
  - Expanded `.github/workflows/ci.yml` to run workspace tests on Linux ARM64 (`ubuntu-24.04-arm`) alongside x86_64, audit Playground dependencies with `npm audit`, verify checked-in Playground `dist/` assets stay in sync, and build and smoke-test `Dockerfile`

### Fixed

- **End-to-end hardening across storage, cluster, object store, SQL, codecs, CLI, and Playground:**
  - Hardened SSRF, network, and server resource protections:
    - Added connect-time DNS IP validation and disabled automatic redirects for `url()` and inline `S3`/`R2` connectors, failing closed on DNS errors and blocking additional cloud metadata and IPv6 special ranges
    - Bounded concurrent Prometheus `/metrics` scrapes and TCP connections, capped Playground terminal WebSocket message and frame sizes, moved Playground file operations off async worker threads, and eliminated upload/download race and stale reaper deletion bugs
    - Sanitized Playground uploaded file names, added per-session OSC-8 link tokens, and fixed `EXPLAIN` formatting for queries ending with `--` comments
    - Fixed daemon startup/stop PID handling, `/dev/stdout` append handling, host-only TLS connection URIs, and `MetastoreHost` shutdown cycles
  - Hardened storage engines, catalog recovery, and object storage:
    - Fixed `StorageSession` cache separation between distributed and local writable handles and enforced `RuntimeFilter` byte-key bounds and memory reservations
    - Fixed `Memory` storage explicit-transaction persistence tracking, out-of-order MVCC LSN publication, ABA-safe search cache generations, and capped-table eviction cleanup
    - Fixed `VectorStore` schema-rename mutation ordering, compaction schema rewrite retry, and binary decoder overflow/bounds checks
    - Added directory `fsync`, atomic cross-device backup copy, in-flight GC attachment guards, and post-commit staging validation in `coordinator-object-store`
    - Preserved `tx_catalog` pending recovery markers on disk publish failure and fixed foreign-key drop order during single-node and cluster restore cleanup
  - Hardened cluster transactions, Raft metastore, replication, and cluster routing:
    - Eliminated 2-node Raft split-brain bootstrap, stale snapshot overwrites, follower failover fallbacks, and unpruned committed 2PC decision eviction
    - Preserved `CHANGE TABLE` schema evolution in metastore canonical snapshot reconciliation and prevented unrelated queries from surfacing stale proposer DDL errors
    - Fixed distributed transaction `INSERT ... SELECT` deadlocks, Phase-2/Phase-3 local prepared-transaction detachment, and safe shard-parallel routing for `INSERT INTO FUNCTION s3Cluster`/`r2Cluster` and persistent `CREATE TABLE ... AS SELECT`
    - Deferred replication bootstrap part/snapshot publication until full SHA-256 verification and prevented repeated bootstrap loops when starting replication with existing tables at LSN 0
    - Validated cluster backup catalog DDL statements strictly before cluster replay
  - Hardened SQL parsing, execution, codecs, Arrow/Parquet, and built-in functions:
    - Fixed a panic on `ORDER BY ... LIMIT 0` in `ranked_limit` and guarded empty heaps in `Best`
    - Bounded postfix expression depth in `coordinator-sql`, redacted secrets inside dollar-quoted bodies, fixed identifier/literal quoting, and fixed `INSERT ... FORMAT` prefix scanning
    - Blocked `Method::Chain` decompression expansion bombs in `coordinator-blocks`, fixed Arrow `Decimal`/`Time32`/dictionary-null validation, and rejected zero Parquet row-group limits
    - Fixed Protobuf import confinement, comment bounds, streaming message limits, and empty-node OOM amplification in `coordinator-fileformat`
    - Hardened `.playground` path confinement against `..` and symlink escapes, made `topK` allocation lazy, tracked memory in `random()`, and guarded `printf` buffer allocation and `t-digest`/`BoundedAcc` edge cases

## [0.1.36] - 2026-12-25

### Fixed

- **Security, access control, and server hardening across HTTP, native TCP, cluster RPC, backups, and replication:**
  - Hardened server and CLI paths in `coordinator-cli`:
    - Blocked path traversal on replicated part relative paths and backup/restore file destinations
    - Capped peer-advertised replication frame sizes and Memory bootstrap buffer allocations to prevent OOM denial-of-service
    - Fixed audit log secret redaction, daemon/supervisor lifecycle cleanup, and cluster/metastore transport error handling
    - Cleaned up staged replication directories on commit, mismatch, and error paths
  - Fixed backup and restore safety in `coordinator-engine`, `coordinator-cluster`, and `coordinator-object-store`:
    - Enforced destination allowlists, archive extraction path/size guards, and atomic manifest/registry updates
    - Preserved rollback and cleanup semantics across single-node and distributed backup/restore flows
  - Fixed cluster routing, distributed transactions, and Raft metastore resilience in `coordinator-cluster`, `coordinator-metastore`, and `coordinator-replication`:
    - Prevented stale in-memory replica state mutations before durable metadata writes succeeded
    - Fixed Raft failover, transport framing, distributed DAG execution, and 2PC participant recovery edge cases
- **Storage durability, crash recovery, and catalog consistency:**
  - Hardened container, WAL, disk, and lock handling in `coordinator-files` and `coordinator-catalog`:
    - Fixed atomic catalog writes, constraint validation, sequence persistence, and transaction commit/abort cleanup
    - Fixed container format validation, recovery replay, disk selection, and lock release edge cases
  - Fixed storage engine correctness in `coordinator-storage-mergecolumns` and `coordinator-storage-memory`:
    - Hardened part loading, mutation/TTL application, compaction, and concurrent version visibility
  - Fixed columnar wire/stream codecs and Arrow/file-format readers in `coordinator-columns`, `coordinator-arrow`, `coordinator-fileformat`, and `coordinator-output`:
    - Added bounds and overflow checks for binary blocks, native wire decoding, LowCardinality/Dynamic columns, Arrow IPC, archives, Protobuf, and XLSX inputs
- **SQL parsing, planning, expressions, and built-in functions:**
  - Fixed SQL parser, planner, and CBO edge cases in `coordinator-sql`, `coordinator-plan`, and `coordinator-expr`:
    - Fixed lambda register scoping (`visit_column_refs` and `replace_columns`) for nested capturing and non-capturing lambdas
    - Fixed CTE indexing in `EXPLAIN` / `viewExplain`, TTL `GROUP BY` `ORDER BY` virtual-column validation, and higher-order/subcolumn binding
    - Fixed CBO selectivity/join-ordering edge cases and block expression evaluation
  - Fixed type, numeric, JSON, calendar, timezone, and function edge cases in `coordinator-types` and `coordinator-functions`:
    - Prevented `Decimal` prefix shift out-of-bounds panics on zero literals with extreme exponents
    - Hardened JSON extraction/parsing, TZif/calendar math, query parameter validation, datetime arithmetic/windows, H3 geo functions, composite/map/string functions, and aggregate kernels (`topk`, ordered-set, collection, event, and stats)
- **Query execution, parallel workers, and window fast paths (`coordinator-exec`):**
  - Fixed window function fast paths for correctness, determinism, and memory/cancellation safety:
    - Fixed `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` without `ORDER BY` being misclassified as a whole-partition frame
    - Replaced `Float64` prefix-sum subtraction in wide sliding `ROWS` `sum`/`avg` windows with a subtraction-free two-stack sliding queue (SWAG) so `NaN`/`Inf` values never poison later frames
    - Fixed `NaN`-only `min`/`max` returning `0.0` instead of `NaN` in fused window aggregates and fixed `Float64` `NaN`/`NULLS FIRST|LAST` ordering in parallel rank-filter and `ORDER BY` Top-N windows
    - Fixed `PeerPart` `u32` overflow splitting peer groups, flipped `ORDER BY ... DESC` streaming tie reversal, negative `lag`/`lead` offset direction, and global sequence tie-breaking (`base + row` instead of `base | row`)
    - Verified block-cursor capability before selecting projected/fused/Top-N window fast paths so unsupported inputs fall back cleanly instead of returning empty results or failing at runtime
    - Fixed cross-worker `ScalarLayout` mismatch handling and per-worker memory reservation handoff during merges
  - Fixed set operations, ranked window limits, column sorting, parallel scans, DML, and runtime checks:
    - Fixed memory tracking and deadline/cancellation checks in `BlockSetOp`, `rank_low_cardinality_string_key`, `WindowCursor`, `ParallelRankFilterAggCursor`, and parallel partition/bucket workers
    - Prevented arm 0 runtime filters from leaking into other `UNION ALL` arms in shared scans and ensured `call.order_by` registers are preserved and remapped in `ranked_window_limit`

## [0.1.35] - 2026-12-25

### Added

- **Online SQL Backups & Restores (`BACKUP`, `RESTORE`, `KILL BACKUP`, `system.backups`) across single nodes and distributed clusters (`coordinator-types`, `coordinator-sql`, `coordinator-plan`, `coordinator-system`, `coordinator-exec`, `coordinator-files`, `coordinator-object-store`, `coordinator-storage`, `coordinator-storage-mergecolumns`, `coordinator-storage-memory`, `coordinator-storage-vectorstore`, `coordinator-engine`, `coordinator`, `coordinator-cluster`, `coordinator-cli`):**
  - Added SQL statements with context-sensitive keywords, canonical formatting, and automatic secret redaction for inline `S3(...)` / `R2(...)` credentials across `system.query_log`, `system.client_history`, `system.backups`, and logs:
    - `BACKUP TABLE [db.]table [PARTITION expr | PARTITION ID 'id'] | DATABASE db | ALL TO File(...) | Disk(...) | S3(...) | R2(...) [SETTINGS ...]`
    - `RESTORE TABLE [db.]table [AS [target_db.]target_table] [PARTITION ...] | DATABASE db [AS target_db] | ALL FROM File(...) | Disk(...) | S3(...) | R2(...) [SETTINGS ...]`
    - `KILL BACKUP 'job_id'`
  - Added neutral storage backup/restore contracts (`TableBackupHandle`, `TableRestoreSession`, `RestoreTableMode`) in `coordinator-storage` implemented across all three persistent engines:
    - `MergeColumns`: raw immutable parts pinned at `snapshot_lsn` with zero recompression, `PARTITION` filtering, zero-copy `RemoteBlobRef` support, and atomic `Create`/`Replace`/`Append` staging via `PendingInsert`
    - `Memory`: point-in-time `Arc<Version>` streaming (`CMEMORY\0`) with optional `compression = 'zstd'` and full `UNIQUE` / `FOREIGN KEY` constraint and search-index restoration
    - `VectorStore`: immutable `seg_*` segments with synthetic pinned `manifest.bin`, exact tombstone revision preservation, and segment prewarming on restore
  - Added full catalog backup & restore preserving dependency order, `AS` database/table AST rewriting (including trigger and procedure bodies), and sequence state:
    - `DATABASE`, `TABLE`, `INDEX`, `PROJECTION`, `TTL`
    - `VIEW`, owned and `TO` `MATERIALIZED VIEW`
    - `DICTIONARY`, scalar/aggregate/table `FUNCTION`, `SEQUENCE` and `IDENTITY` counters, `TRIGGER` (preserving enabled/disabled state), and `PROCEDURE`
  - Added live snapshot isolation, incremental chains, throttling, async execution, and safety controls:
    - Flushes pending `async_insert` buffers before pinning `snapshot_lsn` and releases each table's `SnapshotPin` immediately upon completing that table (`pinned_bytes` telemetry)
    - Incremental `base_backup` chains using local hard links or flat remote S3/R2 references plus same-bucket server-side `CopyObject`
    - Bounded 256 KiB streaming buffers tracked by `MemoryTracker`, token-bucket `max_bandwidth` throttling, `max_concurrency` worker cap, `async = 1` background execution, cooperative `KILL BACKUP` cleanup, and CRC32C verification (`BACKUP_CORRUPTED` on tampering without touching live tables)
    - Restore conflict controls (`mode = 'create' | 'replace' | 'append'`, `allow_non_empty_tables`, `structure_only`)
  - Added `<backups>` security allowlists and defaults in `config.xml`, RBAC privileges (`<backup>` and `<restore>` in `users.xml`), and the `system.backups` virtual table (per-user filtered unless `<system>true</system>`):
    - `<allowed_path>`
    - `<allowed_disk>`
    - `<max_concurrent_jobs>`
    - `<max_concurrency>`
    - `<max_bandwidth>`
    - `<history_size>`
  - Added distributed cluster backup & restore orchestration (`coordinator-cluster`, native protocol v21):
    - New inter-node RPCs: `REQUEST_BACKUP_SHARD` (`49`), `REQUEST_RESTORE_SHARD` (`50`), and `REQUEST_KILL_BACKUP` (`51`)
    - Raft `catalog_version` alignment, parallel direct-to-destination shard writes (`<dest>/shards/<shard_id>/`), atomic `cluster_backup.json` (`CDBCLUSTERBACKUP1`) publication, cascading abort/cleanup on error or `KILL BACKUP`, cross-topology shard slice restore (with opt-in `strict_topology = 1`), and single-node restore of cluster backups
  - Added 8 new error codes in `coordinator-types` (`knowledge/errors.md`, `docs/operations/error-codes.mdx`):
    - `1131` `BACKUP_ALREADY_EXISTS`
    - `1132` `BACKUP_NOT_FOUND`
    - `1133` `BACKUP_TABLE_NOT_EMPTY`
    - `1134` `BACKUP_DESTINATION_NOT_ALLOWED`
    - `1135` `BACKUP_SCHEMA_MISMATCH`
    - `2004` `BACKUP_CORRUPTED`
    - `6010` `BACKUP_WAS_CANCELLED`
    - `6011` `TOO_MANY_BACKUPS`
  - Updated documentation:
    - `docs/sql/statements/backup-restore.mdx`
    - `docs/sql/statements/overview.mdx`
    - `docs/sql/meta/overview.mdx`
    - `docs/operations/storage/backup-and-restore.mdx`
    - `docs/operations/configuration/overview.mdx`
    - `docs/operations/security/overview.mdx`
    - `docs/operations/error-codes.mdx`
    - `docs/navigation.json`
    - `docs/glossary.mdx`

## [0.1.34] - 2026-12-24

### Changed

- **Renamed the single-file executable from `coordinator-db` to `coordinatordb` (`coordinator-cli`):**
  - Updated the compiled binary name, `PRODUCT` identifier, CLI usage text, interactive console banner, manual page headers, HTTP `User-Agent`, and startup hints to `coordinatordb`
  - Renamed OS-locked background runtime metadata files:
    - `coordinator-db.pid` → `coordinatordb.pid`
    - `coordinator-db.supervisor.pid` → `coordinatordb.supervisor.pid`
  - Updated container images, Compose health checks, and release packaging:
    - Container binary path `/usr/local/bin/coordinatordb`, `ENTRYPOINT`, and `HEALTHCHECK` in `Dockerfile`, `Dockerfile.release`, and `docker-compose.yml`
    - Release archives renamed to `coordinatordb-<target>.tar.gz` in `.github/workflows/release.yml`
  - Updated documentation, CLI tests, issue templates, Docker Hub README, and benchmark runner to reference `coordinatordb`

## [0.1.33] - 2026-12-24

### Added

- **Dedicated Prometheus `/metrics` exporter and lock-free runtime telemetry (`coordinator-files`, `coordinator-system`, `coordinator-exec`, `coordinator-storage`, `coordinator-storage-mergecolumns`, `coordinator-engine`, `coordinator`, `coordinator-cli`):**
  - Added a zero-dependency dedicated Prometheus HTTP exporter (`crates/coordinator-cli/src/prometheus.rs`, `PrometheusServer`, `PrometheusEncoder`) speaking Prometheus Text Exposition Format 0.0.4 (`text/plain; version=0.0.4; charset=utf-8`, `Cache-Control: no-store`):
    - Binds independently of `<http>` (works even when `<http><enabled>false</enabled></http>`) with startup host/port collision checks against `<native>` and `<http>`
    - Serves `GET` and `HEAD` on the configured path, returns `405 Method Not Allowed` (`Allow: GET, HEAD`) for other methods and `404 Not Found` for other paths
    - Runs scrapes on `tokio::task::spawn_blocking` and bypasses SQL admission limits and `QueryWorkerPool` so monitoring stays responsive under overload
    - Supports optional HTTP Basic Auth (`<require_auth>true</require_auth>`) requiring `<admin>true</admin>` or `<system>true</system>` (`401`/`403`, fail-closed on non-loopback when `users.xml` is empty, audited under `"interface": "prometheus"` and counted in `coordinatordb_auth_failures_total`)
  - Added strictly validated `<metrics><prometheus>` XML configuration (`crates/coordinator-cli/src/config/mod.rs`, `templates/config.xml`):
    - `<enabled>` (default `false`)
    - `<host>` (default `127.0.0.1`)
    - `<port>` (default `24703`, `0` selects an ephemeral port)
    - `<path>` (default `/metrics`, must start with `/` and exclude whitespace, `?`, and `#`)
    - `<require_auth>` (default `false`)
    - `<include_tables>` (default `false`)
  - Added zero-overhead, lock-free telemetry hooks across the engine and storage stack (`QueryMetrics` stays disabled with a single relaxed `AtomicBool` check and zero allocations unless the exporter is enabled, and operates independently of `<query_log><enabled>`):
    - `StoreCaches::try_get` in `coordinator-files` so scrapes never lazily allocate empty caches
    - Cross-platform `ProcessMetrics`, `process_metrics()`, `open_file_limit()`, and `ProcessList::count()` in `coordinator-system`
    - Lock-free `SpillCounters` (`sort`, `sort_merge`, `aggregate`, `other`) with 64 KiB batched flushing in `coordinator-exec`
    - `EngineCacheStats` and lock-free `PartCache` hit/miss/eviction counters in `coordinator-storage` and `coordinator-storage-mergecolumns`
    - Fixed-array `QueryMetrics` (14-bucket latency histograms, `(status, kind, interface)` query counters, `ErrorCategory` counters, cumulative rows/bytes read and written), stack-allocated `TelemetryTrack` in `PendingQueryLog`, and point-in-time snapshot accessors on `ServerContext` (`coordinator-engine`, re-exported via `coordinator`)
    - Lock-free CLI counters for active/rejected connections and queries, per-lane `QueryWorkerPool` active/queued jobs, `HttpSessionStore::active_count()`, and `ServerAuthCounters`
  - Exposed 13 `coordinatordb_*` metric families:
    - Server build metadata, start timestamp, and uptime
    - OS process RSS, user/system/total CPU seconds, and open/max file descriptors
    - Tracked memory (`used`, `peak`, `spillable`, `limit`)
    - Active/limit/protocol connections, stateful HTTP sessions, running queries, SQL worker pool lanes, admission rejections, and auth failures
    - Completed query counts, error counts by `ErrorCategory`, 14-bucket latency histograms, rows/bytes read and written, and disk spill bytes/files
    - Engine in-memory caches (`part_cache`, `uncompressed_cache`) and S3/R2 local block cache and remote request/byte counters
    - Catalog/storage summary, per-disk capacity/free/health gauges, and opt-in per-table gauges (`<include_tables>true</include_tables>`)
    - Background maintenance worker/queue/completion counters
    - Asynchronous insert queue depth, memory cap, and flush counters
    - `query_log` and `client_history` system log buffer/drop/flush/error counters
    - Active/pending/failed `CHANGE TABLE` mutations and refreshable materialized view status/refresh/retry metrics
    - Active/oldest-age local MVCC transactions and active/in-doubt distributed 2PC transactions
    - Live cluster node liveness/read-only/failure gauges, replication lag/paused/bytes counters, and embedded Raft metastore leadership/term/index/catalog/quorum gauges
  - Updated documentation:
    - `docs/operations/metrics.mdx`
    - `docs/navigation.json`
    - `docs/operations/overview.mdx`
    - `docs/operations/configuration/overview.mdx`
    - `docs/operations/logging.mdx`
    - `docs/operations/security/overview.mdx`
    - `docs/server/overview.mdx`
    - `docs/server/http-api.mdx`
    - `docs/server/setup.mdx`
    - `docs/guides/security/monitor-coordinatordb-with-system-tables.mdx`
    - `docs/guides/security/run-coordinatordb-in-production.mdx`
    - `docs/glossary.mdx`

## [0.1.32] - 2026-12-24

### Added

- **Dense string, numeric, null-map, and per-stream ZSTD dictionary column codecs (`coordinator-blocks`, `coordinator-storage-mergecolumns`, `coordinator-columns`, `coordinator-expr`, `coordinator-plan`):**
  - Implemented 100% safe Rust block codecs in `coordinator-blocks` (zero `unsafe`) backed by `fastlanes` (`0.8`), `fsst-rs` (`0.7`), and `zstd` (`0.13` with `zdict_builder`):
    - `Method::StringPacked` (`0x93`) — whole-string-aligned `Split`, block-local `Dict` (`u8`/`u16` codes with raw, outer-compressed, or FSST keys), and `FSST` blocks with O(1) selective row decoding and length pre-filtering
    - `Method::Rle` (`0x94`) — Run-Length Encoding for 1/2/4/8/16-byte fixed-width streams and null maps (collapsing constant blocks to 21 bytes) with run-level pushdown helpers
    - `Method::BitPacked` (`0x95`) — FastLanes 1024-element SIMD Frame-of-Reference (`FoR`), transposed `Delta`, and raw bit-packing for 1–8 byte integer-backed streams
    - `Method::Alp` (`0x96`) — lossless, bit-exact ALP and ALP-RD floating-point compression for `Float32` and `Float64` preserving every IEEE-754 bit pattern (`-0.0`, `±Inf`, subnormals, `NaN` payloads)
    - `Method::ZstdDict` (`0x97`) — raw ZSTD blocks compressed with a per-stream trained dictionary and thread-safe `CompiledZstdDict` wrappers
  - Added composable three-stage SQL `CODEC(...)` validation and execution (`crates/coordinator-storage-mergecolumns/src/codec.rs`) across `String`, `Nullable(...)`, numeric/temporal, and composite (`Array`, `Map`, `Tuple`, `Variant`) columns:
    - Stage A transforms: `Delta`, `DoubleDelta`, `Gorilla`, `T64`
    - Stage B structural codecs: `DICT`, `FSST`, `DICT, FSST`, `RLE`, `BITPACK`, `Delta, BITPACK`, `ALP`
    - Stage C outer compressors: `NONE`, `LZ4`, `ZSTD[(level)]`, `ZSTD_DICT[(level)]` (`-5` to `22`, default `3`)
    - Cold-tier lifecycle support for `TTL ... RECOMPRESS CODEC(ZSTD_DICT[(level)])`
  - Added zero-config automatic packing on default `MergeColumns` streams:
    - Whole-string boundary block cutting with automatic `Dict` / `FSST` / `Split` / `LZ4` selection for `String` streams
    - Automatic `RLE`, FastLanes `BitPacking`, and `ALP` / `ALP-RD` packing alongside seekable `Method::Packed` progressions (`read_progression`)
    - Automatic `RLE` null-map packing on `Nullable(T)` columns
  - Added bounded streaming per-stream ZSTD dictionary training and full part-lifecycle persistence:
    - Samples up to 2 MiB of initial raw blocks (requiring at least 16 KiB) to train a 4–64 KiB dictionary, falling back to plain `ZSTD` on tiny parts
    - Persists CRC32C-verified `<stem>[.<path>].zdict` files tracked via `StreamMeta::dict_bytes` in `PartMeta` v18 and cached in `PartCache` (`EntryKey::ZstdDict`) with `MemoryTracker` accounting
    - Integrated across hard-links, mutations, merges, TTL expiration/recompression, `DETACH`/`ATTACH`, crash recovery, replication, and `system.data_parts`
  - Added encoded reader and `PREWHERE` fast paths with deferred materialization (preserving `read_progression` and `UncompressedCache`):
    - Constant `RLE` null-map bypass (`ColumnBuffer::append_constant_null_map`) and run-level `RLE` predicate pushdown
    - Direct zero-expansion dictionary column construction (`ColumnBuffer::from_string_dict_u8/u16`) and dictionary-level `PREWHERE` evaluation
    - `FSST` binary length pre-filtering and O(1) selective row decoding
  - Updated documentation:
    - `docs/sql/table-engines.mdx`
    - `docs/guides/performance/design-fast-sorting-keys-and-codecs.mdx`
    - `docs/sql/statements/create-table.mdx`
    - `docs/glossary.mdx`

## [0.1.31] - 2026-12-24

### Added

- **Full `EXPLAIN ANALYZE` execution profiling and static `EXPLAIN (FORMAT JSON)` across local and distributed queries:**
  - Added full `EXPLAIN` option syntax with zero overhead when profiling is disabled and full backwards compatibility for plain `EXPLAIN <stmt>` (including rejecting `EXPLAIN QUERY PLAN`):
    - `EXPLAIN ANALYZE <stmt>` (shorthand with `FORMAT TREE` and `IO TRUE`)
    - `EXPLAIN ANALYZE (FORMAT TREE | TEXT | JSON [, IO | BUFFERS [TRUE | FALSE]]) <stmt>`
    - `EXPLAIN (ANALYZE [TRUE | FALSE], FORMAT TREE | TEXT | JSON, IO | BUFFERS [TRUE | FALSE]) <stmt>`
    - Static `EXPLAIN (FORMAT JSON) <stmt>` returning a single-row JSON plan without executing side effects
    - Table-subquery profiling via `SELECT * FROM (EXPLAIN [ANALYZE] [(...)] SELECT ...)`
  - Added execution-time operator profiling (`QueryProfiler`, `ProfileNode`, `ProfiledBlockCursor`, `ProfiledRowCursor`, `WorkerCpuGuard`, `RemoteIoCallGuard`) across `SELECT`, `INSERT`, `UPDATE`, `DELETE`, and `MERGE`:
    - `TREE` (Unicode box-drawing), `TEXT` (plain ASCII indentation), and single-row `JSON` (`version: 1`) renderers
    - Exclusive `self` time (`self_ms`, `self_pct`) vs inclusive `total` time (`total_ms`) and `first_block_ms`
    - Actual vs CBO-estimated row counts with automatic `[!]` (`misestimate: true`) warnings when estimates diverge by at least 10×
    - Fused physical `[fast-path]` operator attribution (such as `RankedLimit` and `DirectJoinAggregate`) without disabling any cursor capability or optimization
    - Parallel execution `Parallel: N workers (cpu: ..., wall: ...)` timing across `run_scan_workers`, `ParallelCursor`, and `RankedLimit`
    - Query-wide and per-operator peak memory and disk spill tracking (`spill_bytes`, `spill_runs`)
    - Runtime filter build and apply telemetry (`exact set`, `Bloom`, or `bypassed`)
    - Safe DML profiling inside `BEGIN; EXPLAIN ANALYZE ...; ROLLBACK;` with read-only transaction/replica/stream enforcement, ACL authorization, and `allow_unfiltered_mutations` validation
  - Added zero-overhead lock-free storage and object-store telemetry (`ScanMetrics`, `ScanRequest::metrics`, `RemoteIoCounters`):
    - `MergeColumns`: part and granule pruning (`partition`, `pk`, `index`, `rf`, `prewhere`), `rows_scanned`, `rows_after_prewhere`, `rows_pruned_runtime_filter`, compressed vs uncompressed bytes, local `PartCache`/uncompressed cache hits and misses, `projection_used`, and vector/text/QBit `search_*` metrics
    - `Memory`: sequential, parallel morsel, and HNSW/BM25 search metrics without double-counting split blocks
    - `VectorStore`: sequential, parallel, `PREWHERE`, `prefilter`/`acorn`/`hnsw`/`bm25` search metrics, and compressed/uncompressed byte estimates
    - `ObjectFileStore` / `LocalBlockCache`: remote S3/R2 request count, remote bytes read, and local block-cache hit ratio in query headers and per-scan `Remote:` lines
  - Added distributed cluster `EXPLAIN ANALYZE` (`RoutePlan::ExplainAnalyzeDistributed`) and static distributed `EXPLAIN (FORMAT JSON)` without wire-protocol changes:
    - Real execution profiling across `distributed_level1`, `distributed_dag`, and `distributed_coordinator` paths
    - Per-stage `wall_ms`, `rows`, `exchange_bytes`, and per-shard latency/row/wire-byte breakdowns
    - Automatic `[SKEW WARNING]` (`skew_warning: true`) when `shards >= 2`, `max_ms > 2.0 * median_ms`, and `max_ms >= 5.0 ms`
    - Preserves `RoutePlan::LocalOnly` for local, `system.*`, and `TEMPORARY` queries
  - Added a built-in **Visual Plan Explorer** in the Browser Playground (`coordinator-playground`):
    - **Explain Plan** header action opening a light/dark-theme modal pre-filled with the active console's last query and database
    - **Analyze** (`EXPLAIN (ANALYZE, FORMAT JSON)`) and **Plan Only** (`EXPLAIN (FORMAT JSON)`) modes with `Visual Tree` / `Raw JSON` switching and JSON copy
    - Summary KPI bar (Planning, Execution, Peak RAM, Spill, Output Rows, Remote I/O, and distributed Exchange/Skew)
    - Interactive collapsible operator tree with color-coded `% self time` bars, `[fast-path]` and `[!]` misestimate badges, expandable storage/cache/search details, and distributed stage wave & shard breakdown tables
  - Updated user documentation:
    - `docs/sql/statements/explain.mdx`
    - `docs/operations/performance/my-workload-is-slow.mdx`
    - `docs/server/playground.mdx` (Visual Plan Explorer overview)

## [0.1.30] - 2026-12-23

### Added

- **Persistent `system.query_log` telemetry table (`coordinator-system`, `coordinator-plan`, `coordinator-exec`, `coordinator-engine`, `coordinator`, `coordinator-cli`):**
  - Added a persistent `MergeColumns` log table `system.query_log` (`ORDER BY (finished_at, query_id)`, `TTL finished_at + INTERVAL 14 DAY DELETE` by default) recording every completed query (`ok`, `error`, `cancelled`, `timeout`) exactly once across:
    - non-streaming SQL statements and DDL
    - streaming `SELECT` queries (including early-drop cancellation)
    - multi-chunk streaming `INSERT` batches (`finish_batch` and `abort_batch`) and flushed asynchronous inserts
    - prepared statement APIs (`PREPARE`, `EXECUTE`, `DEALLOCATE`)
    - transport-level parse errors on Native TCP and HTTP
  - Exposed 29 columns matching `system.running_queries` conventions:
    - `finished_at DateTime64(3)`
    - `started_at DateTime64(3)`
    - `duration_ms UInt64`
    - `status LowCardinality(String)` (`'ok'`, `'error'`, `'cancelled'`, or `'timeout'`)
    - `error_code UInt32`
    - `error_name LowCardinality(String)`
    - `error_message String` (secret-redacted)
    - `query_id String`
    - `initial_query_id String`
    - `statement_kind LowCardinality(String)`
    - `query_fingerprint UInt64`
    - `query_text String` (secret-redacted, `INSERT` payload stripped, UTF-8-safe truncated)
    - `user_name LowCardinality(String)`
    - `database_name LowCardinality(String)`
    - `client_interface LowCardinality(String)`
    - `client_application LowCardinality(String)`
    - `invoking_agent LowCardinality(String)`
    - `peer_ip IPv6`
    - `is_internal_query UInt8`
    - `rows_read UInt64`
    - `bytes_read UInt64`
    - `rows_written UInt64`
    - `bytes_written UInt64`
    - `result_rows UInt64`
    - `result_bytes UInt64`
    - `peak_memory_bytes Int64`
    - `peak_thread_count UInt64`
    - `used_tables Array(String)` (sorted unique `database.table` references collected across plans and DDL)
    - `query_settings Map(LowCardinality(String), LowCardinality(String))`
  - Added `<query_log>` XML configuration in `config.xml` and `QueryLogConfig` on `EngineConfig` with validated options:
    - `enabled` (default `true` in `config.xml` / server `Config::default()` and `QueryLogConfig::default()`; opt-in `false` via `QueryLogConfig::disabled()` in embedded `EngineConfig::default()`)
    - `flush_interval_ms` (default `7500`, minimum `100`)
    - `flush_batch_size` (default `1024`)
    - `max_buffer_rows` (default `16384`, hard RAM cap dropping excess entries with an atomic dropped-row counter instead of causing OOM)
    - `ttl_days` (default `14`, `0` disables automatic TTL deletion)
    - `min_duration_ms` (default `0`, filters fast `ok` queries while always logging failures, timeouts, and cancellations)
    - `log_internal_queries` (default `false`; internal flushes, `SYSTEM FLUSH LOGS`, and writes/DDL targeting `system.query_log` never recursively log themselves)
    - `max_query_text_bytes` (default `65536`, `0` disables truncation)
  - Extended `SystemLogService` (`FileStore::caches()` buffers without `Arc` cycles) with:
    - independent periodic flush scheduling per log table
    - automatic flush-on-read for `system.query_log`
    - explicit `SYSTEM FLUSH LOGS [system.query_log | query_log]` support
    - synchronized buffer clearing on `TRUNCATE TABLE` and `DROP TABLE`
    - clean shutdown flushing for disk-backed databases
    - private-table RBAC requiring `<system>true</system>` or `<select><table>system.query_log</table></select>`
  - Updated system tables, configuration, logging, security, monitoring, storage, and glossary documentation.

### Changed

- **Longer default retention for `system.client_history` (`coordinator-engine`, `coordinator-cli`):**
  - Increased the default `MergeColumns` TTL window for `system.client_history` (`<client_history><ttl_days>`) from `30` days to `180` days (6 months).

## [0.1.29] - 2026-12-23

### Added

- **Built-in `chart` output format for Unicode terminal text and standalone SVG visualizations (`coordinator-fileformat`, `coordinator-output`, `coordinator-engine`, `coordinator-cli`):**
  - Added an output-only, TTY-friendly `chart` format (`FORMAT chart`, bringing the total to 23 built-in formats and 20 output formats) with automatic column-role inference, explicit role overrides, `'auto'` chart selection, and 15 chart types:
    - `line` — continuous series with automatic X sorting for numeric and date/time axes
    - `area` — filled regions under each series curve
    - `stacked_area` — cumulatively stacked non-negative filled areas over X
    - `step` — staircase transitions `(x_i, y_i) -> (x_{i+1}, y_i) -> (x_{i+1}, y_{i+1})`
    - `bar` — horizontal bars for categorical X axes and vertical grouped bars for numeric or date/time axes (summing duplicate X values per series)
    - `stacked_bar` — stacked non-negative horizontal (categorical X) or vertical (numeric/time X) bars
    - `scatter` — unlinked `(x, y)` point clouds
    - `bubble` — three-variable `(x, y, size)` plots with non-negative bubble sizes and optional series grouping
    - `histogram` — auto-binned numeric distributions (`chart_bins` or automatic Sturges / Freedman-Diaconis clamped to `5..40`) with optional series stacking
    - `boxplot` — 5-number summary (`min`, `Q1`, `median`, `Q3`, `max`) box-and-whisker plots per group or numeric column
    - `candlestick` — OHLC financial bars from `(x, open, high, low, close)` or 4 numeric columns
    - `pie` — proportional non-negative shares of 100% (summing duplicate labels)
    - `donut` — proportional ring chart displaying the grand total alongside percentages
    - `sparkline` — compact single-row trend strips per series with aligned `min`, `max`, and `last` summary values in wide or long query form
    - `heatmap` — 1D density stripes, 2D numeric/time binned grids, and categorical-row intensity maps counting rows or summing non-negative value columns
  - Added two built-in renderers selected via `chart_render = 'auto'` (Unicode text on TTY, standalone SVG on pipes, files, and HTTP):
    - Pure-Unicode terminal text renderer using Braille, eighth-block, box-drawing, shade, circle, and candle glyphs, adaptive terminal sizing, and optional 24-bit ANSI colors (`text/plain; charset=UTF-8` over HTTP when `chart_render = 'text'`)
    - Standalone zero-script SVG renderer with embedded light and dark mode themes (`@media (prefers-color-scheme: dark)`), native `<title>` hover tooltips, polyline decimation for large series, and `image/svg+xml; charset=UTF-8` HTTP responses
  - Enforced resource limits (`SQL_LIMIT_EXCEEDED`):
    - `1,000,000` input rows by default via `max_chart_rows` (`0` disables the cap)
    - `100` distinct series per chart (or distinct slices in `pie`/`donut`)
    - `10,000` total bars in `bar`/`stacked_bar` or candles in `candlestick`
    - `1,000` distinct categorical Y rows in `heatmap` or boxes in `boxplot`
    - `1,000` maximum explicit bins in `histogram`
  - Added 14 chart query settings (bringing the total to 61):
    - `chart_kind` (default `'auto'`)
    - `chart_render` (default `'auto'`)
    - `chart_x_column` (default `''`)
    - `chart_y_columns` (default `''`)
    - `chart_series_column` (default `''`)
    - `chart_value_columns` (default `''`)
    - `chart_heading` (default `''`)
    - `chart_text_cols` (default `0`)
    - `chart_text_rows` (default `0`)
    - `chart_svg_width` (default `0`, renders at `800` px)
    - `chart_svg_height` (default `0`, renders at `400` px)
    - `chart_bins` (default `0`, used by `heatmap` and `histogram`)
    - `max_chart_rows` (default `1000000`)
    - `chart_color` (default `'auto'`)
  - Added the `chart` format reference (`docs/sql/formats/chart.mdx`) and updated CLI output format and configuration documentation.

## [0.1.28] - 2026-12-23

### Changed

- **Late-materialized Top-N execution for ordered window queries (`coordinator-exec`, `coordinator-storage-mergecolumns`):**
  - Extended `RankedLimit` (`ops/ranked.rs`) to execute bounded `ROW_NUMBER()` and bounded `ROWS`-frame window queries (`ORDER BY partition_key, row_number() LIMIT N` and `ORDER BY partition_key, window_order LIMIT N`) directly over `RankedScan` with late payload materialization and an O(N) linear pass (`compute_sorted_rows_window` in `ops/window/mod.rs`) for `Float64` running sums and bounded `avg` frames (falling back to single-pass window execution on small primary-key-pruned range scans).
  - Enabled key-first stage-0 threshold pruning (`RankedParts::leading_stage`) in `MergeColumns` when `PREWHERE` filters exclusively on the leading sort column, avoiding decompression of secondary order and payload columns for non-winning partitions.
  - Added cross-lane leading-key count aggregation (`SharedLeadingCutoff`) and full-tuple upper-bound sharing (`SharedTupleCutoff`) across `RankedScan` workers, plus vectorized 8-way chunk skipping for `UInt64` and running-offset scanning for binary `String` in `competitive_leading_rows` (`ops/sortkey.rs`), reducing 10M-row `window_moving_average` latency by ~4.3× (with ~2.6× lower peak query memory) and `window_rank` latency by ~2.0× with zero regressions across other Top-N and window queries.

## [0.1.27] - 2026-12-22

### Added

- **Asynchronous insert buffering (`async_insert`) across embedded, Native TCP, HTTP, and multi-shard cluster modes (`coordinator-sql`, `coordinator-types`, `coordinator-storage`, `coordinator-storage-mergecolumns`, `coordinator-storage-memory`, `coordinator-exec`, `coordinator-system`, `coordinator-engine`, `coordinator-cluster`, `coordinator-cli`):**
  - Added canonical table-order columnar `Block` coalescing (`AsyncInsertQueue` / `AsyncInsertService`) keyed by `(database, table, metadata_revision)` with synchronous caller-side authorization (`Privilege::Insert`), schema binding, defaults/identity evaluation, `Nested` checks, and `CHECK` constraint validation even in fire-and-forget mode (`wait_for_async_insert = 0`).
  - Added columnar fast-path `StorageTable::append_block` for `MergeColumns` and `Memory` (with row-loop fallback for `VectorStore`), atomic downstream incremental Materialized View execution, semi-sync replication waits, and automatic per-entry isolation fallback on `TOO_MANY_PARTITIONS`.
  - Added explicit queue and bucket state machines (`QueueLifecycle`, `BucketState`, `WaiterState`, `FlushTrigger`, `InputBatchMode`) backed by `coordinator-memory` (`MemoryTracker::with_parent` + `Block::with_reservation`), memory-pressure early flush, comprehensive bypass rules (explicit MVCC transactions, `TEMPORARY`/`system.*`, `INSERT INTO FUNCTION`, `INSERT ... SELECT`, `ON CONFLICT`, `REPLACE INTO`, `RETURNING`, `INSERT` triggers, constrained `Memory` tables, replication replay), and synchronous DDL/DML/shutdown flush barriers.
  - Added SQL and protocol support:
    - Pre-source and trailing `INSERT ... SETTINGS name = value [, ...]` syntax (including streaming `FORMAT` payloads)
    - `SYSTEM FLUSH ASYNC INSERT QUEUE [[db.]table]` (broadcast across all online shards in cluster mode)
    - HTTP URL query-string support for any valid query setting (for example `?query=...&async_insert=1&wait_for_async_insert=0`) and HTTP status mappings (`503` for `ASYNC_INSERT_QUEUE_FULL`, `504` for `ASYNC_INSERT_TIMEOUT`)
    - Cluster session `async_insert` override propagation on routed `INSERT ... VALUES` and streaming `INSERT ... FORMAT`
  - Added 6 query settings (bringing the total to 47):
    - `async_insert` (default `0`)
    - `wait_for_async_insert` (default `1`)
    - `wait_for_async_insert_timeout` (default `120` seconds)
    - `async_insert_max_data_size` (default `10485760`, 10 MiB)
    - `async_insert_busy_timeout_ms` (default `200` ms)
    - `async_insert_stale_timeout_ms` (default `0` ms)
  - Added the `<async_insert>` section in `config.xml` (`<enabled>`, `<wait_for_async_insert>`, `<wait_for_async_insert_timeout_sec>`, `<max_data_size>`, `<busy_timeout_ms>`, `<stale_timeout_ms>`, `<max_queue_memory>`, `<max_concurrent_flushes>`, `<history_size>`).
  - Added the `system.async_inserts` observability table (15 columns covering live `Collecting`/`Flushing` buckets and bounded `Completed`/`Failed` history) and error codes `ASYNC_INSERT_QUEUE_FULL` (`6008`) and `ASYNC_INSERT_TIMEOUT` (`6009`).

## [0.1.26] - 2026-12-22

### Added

- **Built-in `coordinator-db ping` health probe subcommand (`coordinator-cli`):**
  - Added a blocking `std::net` `coordinator-db ping` subcommand with zero new runtime dependencies for container `HEALTHCHECK`s and Kubernetes probes without `curl` or a shell:
    - `--url URL` for plain `http://` `2xx` status probes (default `http://127.0.0.1:24702/ping`)
    - `--addr HOST:PORT` for HTTP (`http://HOST:PORT/ping`) or raw TCP connect probes when combined with `--tcp` (default TCP target `127.0.0.1:24700`)
    - `--config PATH` to auto-detect the HTTP `/ping` or native TCP listener from `config.xml` (mapping wildcard `0.0.0.0` / `::` to loopback)
    - `--timeout SECONDS` (default `5`, range `1`–`86400`) enforcing a single wall-clock deadline and mapping failures to `CONFIGURATION_ERROR`, `TIMEOUT_EXCEEDED`, `IO_ERROR`, or `PROTOCOL_ERROR`
- **Native Kubernetes-friendly `<cluster>` XML configuration (`coordinator-cli`):**
  - Added three backwards-compatible `<cluster>` capabilities so StatefulSet pods and bare-metal clusters can mount a single static read-only `config.xml` without shell templating or secret duplication:
    - `<secret_file>` in `<self>`, `<node>`, and `<replica>` (resolved relative to `config.xml`, whitespace-trimmed, non-empty, mutually exclusive with `<secret>`, `<user>`, and `<password>`)
    - Strict post-XML `${ENV_VAR}` expansion (`[A-Za-z_][A-Za-z0-9_]*`) scoped exclusively to `<self><id>` and `<self><address>`
    - Automatic self-exclusion when a shared `<nodes>` list contains a `<node>` whose `<id>` matches `<self><id>` (validating the entry, adopting omitted `<self><address>`/`<self><replicas>`, and rejecting duplicates or address mismatches)

### Security

- **Zero-CVE distroless container runtime and automated Trivy release gating (`Dockerfile`, `Dockerfile.release`, `docker-compose.yml`, `.github/workflows/release.yml`):**
  - Replaced the `debian:bookworm-slim` runtime stage (along with `curl`, `apt`, and `/bin/sh`) with `cgr.dev/chainguard/glibc-dynamic:latest` running as numeric non-root `10001:10001` with preserved Wolfi CA certificates and root-owned read-only `/usr/local/bin/coordinator-db`.
  - Replaced `curl` shell-form container and Docker Compose health checks with exec-form `["/usr/local/bin/coordinator-db", "ping", "--config", "/etc/coordinatordb/config.xml", "--timeout", "3"]`.
  - Added a `cgr.dev/chainguard/busybox:latest` native-platform build prep stage in `Dockerfile.release` (zero QEMU emulation) and a Trivy vulnerability scan gate (`CRITICAL,HIGH`) on published release images in `.github/workflows/release.yml`.

## [0.1.25] - 2026-12-22

### Added

- **Cost-Based Optimizer (CBO), join reordering, and runtime Bloom + Min/Max join filters (`coordinator-plan`, `coordinator-exec`, `coordinator-storage`, `coordinator-storage-mergecolumns`, `coordinator-storage-memory`, `coordinator-storage-vectorstore`, `coordinator-cluster`):**
  - Added deterministic cost-based cardinality and selectivity estimation (`coordinator-plan/src/cbo/`) backed by engine-neutral `TableStats` and `ColumnStats` (`null_count`, `distinct_count`, `min_value`, `max_value`, `avg_byte_width`) implemented without full-table scans across:
    - `MergeColumns` (part metadata, primary-key `PrefixStats`, `PartPartitionMeta`, bounded `MinMax` skipping-index blocks, `LowCardinality` dictionaries, and a bounded granule-0 sample with Good-Turing/Haas-Stokes NDV extrapolation)
    - `Memory` (O(1) version totals plus bounded live-block sampling)
    - `VectorStore` (segment metadata and bounded sampling)
    - Distributed clusters (`ClusterStatsProvider` for reproducible stage plans with zero local disk I/O)
  - Added cost-based join reordering (`cbo/join_order.rs`) with exact subset Dynamic Programming (left-deep and bushy trees) for up to 10 tables and deterministic greedy GOO fallback beyond 10 tables, evaluating CPU, I/O, hash-build memory, L3-cache pressure, and runtime-filter savings while strictly respecting outer, semi, anti, `ASOF`, `LATERAL`, aggregation, window, limit, and `RowLocator` semantic barriers and folding pure register permutations into enclosing `Aggregate`/`Project` nodes.
  - Added lock-free, memory-tracked runtime join filters (`RuntimeFilter`, `SplitBlockBloom`, exact `SmallKeySet` up to 64 keys, and `MinMaxEnvelope`) published via statement-scoped `RuntimeFilterRegistry` and pushed down across:
    - `MergeColumns` part pruning, primary-key granule pruning, single-column `MinMax`/`Set`/`BloomFilter` skipping indexes, and key-first `read_stages` column filtering
    - `Memory` and `VectorStore` scans
    - Distributed remote shard scan pushdown (`IN` / `MinMax` remote predicates with local residual Bloom enforcement)
  - Extended `EXPLAIN` output with CBO `Estimated rows` and `RuntimeFilter: build` / `RuntimeFilter: apply` annotations.
  - Added four session/statement query settings (bringing the total to 41):
    - `enable_cbo` (default `1`)
    - `enable_join_reordering` (default `1`)
    - `enable_runtime_bloom_filters` (default `1`)
    - `runtime_filter_max_bytes` (default `8388608`, 8 MiB)

### Changed

- **Modular executor architecture and window execution improvements (`coordinator-exec`):**
  - Decomposed the monolithic `ops/window.rs`, `ops/join.rs`, `ops/aggregate.rs`, and `ops/parallel.rs` files into cohesive submodule trees under `ops/window/`, `ops/join/`, `ops/aggregate/`, and `ops/parallel/`.
  - Upgraded general window ranking (`rank`, `dense_rank`, `percent_rank`, `cume_dist`) to O(N) peer-group iteration and bounded `ROWS` `Float64` `sum`/`avg` sliding frames to O(N) subtraction-free accumulation (preserving exact `NaN`, `Inf`, and magnitude semantics).

## [0.1.24] - 2026-12-19

### Added

- **Durable S3 / Cloudflare R2 object-storage backups and restores (`coordinator-object-store`, `coordinator-cli`):**
  - Upgraded the offline backup manifest format to JSON (`CDBBACKUP3`) and added durable object-blob backup and restore modes that remain fully immune to live background compaction, `DROP TABLE`, and remote garbage collection:
    - Default local self-contained mode downloading all live referenced blobs into `disks/<disk>/blobs/<2hex>/<uuid>.blob` with streaming CRC32C verification
    - `--remote-prefix PREFIX` for fast server-side S3/R2 `CopyObject` into an isolated non-overlapping prefix (zero blob traffic through the CoordinatorDB host) and safe side-by-side prefix override during `restore`
    - `--remote-connection NAME` for cross-bucket / cross-account DR backups and restores via named `<connections>` entries (bounded-memory streaming with CRC32C verification or automatic `CopyObject` when sharing a bucket)
    - `--base-backup DIRECTORY` for incremental object-blob deduplication (hard-linking unchanged local blobs or reusing verified unchanged remote backup keys)
- **Go client documentation:**
  - Added the Go client guide (`docs/clients/go.mdx`) and links to the official zero-dependency [`coordinatordb/coordinatordb-go`](https://github.com/coordinatordb/coordinatordb-go) client and `database/sql` driver.

### Fixed

- **Object-storage backup durability and restore isolation (`coordinator-cli`, `coordinator-object-store`):**
  - Fixed `coordinator-db backup` on S3/R2 disks previously copying only local metadata (`meta.ckpt`, `meta.wal`) without preserving remote blobs, which caused backups to become unrecoverable once background merges or remote garbage collection removed old objects.
  - Prevented offline `backup` and `restore` from spawning background remote GC threads, carrying stale `gc_queue` entries into backed-up or restored metadata, or overwriting remote `_meta/latest.json` during restore verification.

## [0.1.23] - 2026-12-19

### Added

- **Stateful HTTP sessions and multi-request transactions (`coordinator-cli`):**
  - Added stateful HTTP session support to the HTTP SQL endpoint (`/`) so JDBC, Go, and HTTP clients can run real multi-request ACID transactions, savepoints, `USE`, `SET`, temporary tables, and `PREPARE`/`EXECUTE` over HTTP:
    - `session_id` query parameter (1–128 ASCII characters from `[A-Za-z0-9._-]`)
    - `session_timeout` sliding idle timeout in seconds
    - `session_check=1` guard rejecting missing or expired sessions with `INVALID_TRANSACTION_STATE` instead of silently recreating a fresh session
    - `session_close=1` on `POST` to immediately tear down a session and roll back any uncommitted transaction
    - `X-CoordinatorDB-In-Transaction` response header (`1` or `0`, exposed via CORS) reflecting live server-side transaction state
  - Enforced per-user session ownership (`ACCESS_DENIED`), exclusive in-flight session checkout (`INVALID_TRANSACTION_STATE`), configurable `<http><sessions>` limits (`default_timeout`, `max_timeout`, `max_sessions`), and background reaping of expired idle sessions with automatic local and distributed transaction rollback.
- **Richer server startup diagnostics (`coordinator-db serve`):**
  - Added startup `Application` records covering host resources, active configuration, security, catalog load time, and disk capacity:
    - `CPU: <cores> core(s) (<arch>), PID: <pid>`
    - `Memory limit: <size|unlimited> (part cache: <size|off>, uncompressed cache: <size|off>)`
    - `Config file: <path>` whenever a `config.xml` is loaded
    - `Authentication: <count> user(s) loaded` (or a `<Warning>` when no users are configured and passwordless `default` access is active)
    - `Loaded <databases> database(s), <tables> table(s) in <seconds> sec.`
    - `Total disk space: <size> (<bytes> bytes)` and `Available disk space: <size> (<bytes> bytes)` for the database filesystem
    - `Audit log: <path>` and `Recovery journal (PITR): <path>` when configured
    - `Storage disks: <count> configured (...)` when additional local, S3, or R2 disks are configured beyond `default`
    - `<Warning>` records when free disk space drops below `10%` or `1 GiB`, when the process open-file limit (`ulimit -n`) is below `4096`, or when the native listener binds a non-loopback address without TLS
  - Reported `(tcp+tls)` instead of `(tcp)` in `Listening for native protocol` when native TLS is enabled.
- **Interactive client startup banner (`coordinator-db client`):**
  - Included user name, target database, and TLS indicator in the connection line (`Connecting to <addr> as user '<user>' (database '<db>'[, TLS]).`).
  - Added a warning after handshake when the client version differs from the server version.
  - Updated the interactive console hint to show `'help'`, `'exit'`, and `Ctrl+D`.

## [0.1.22] - 2026-12-19

### Added

- **Server and session introspection SQL functions (`system.sql_functions`):**
  - Added case-insensitive, O(1)-block-evaluated zero-argument scalar functions with shared server start time across sessions, live `system.client_connections` UUID matching, and propagation across parallel workers and `UPDATE` / `CHANGE TABLE ... UPDATE` / `DELETE` mutations (and made `current_database()` case-insensitive):
    - `version()`
    - `current_user()`
    - `uptime()`
    - `host_name()`
    - `current_schema()`
    - `database()`
    - `connection_id()`
- **Packaging and client documentation:**
  - Automated Homebrew tap formula updates on stable releases in GitHub Actions and added Homebrew installation instructions for macOS and Linux.
  - Added documentation for the JDBC driver and SQL IDEs (DataGrip and DBeaver).

### Fixed

- **Embedded Raft metastore quorum error reporting:**
  - Fixed `MetastoreService::write_command` to return `NO_METASTORE_QUORUM` (instead of a raw transport `IO_ERROR` or `NOT_METASTORE_LEADER`) when forwarding a write from a follower fails because the Raft leader is unreachable or quorum is lost.

## [0.1.21] - 2026-12-17

### Added

- **Remote Parquet/Arrow IPC, Excel (`xlsx`), and archive containers across `url()`, `file()`, `s3()`, and `r2()`:**
  - Generalized HTTP `Range` reading (`BufferedRangeReader`) with `HEAD` and `Range: bytes=0-0` probing, `128 KiB` tail prefetching, `1 MiB` forward read-ahead, column projection pushdown, SSRF checks on every redirect/range hop, and automatic fallback to a bounded `InputSpool` (`max_input_temp_file_bytes`).
  - Added `url()` support for:
    - `parquet`
    - `arrow_file`
    - `arrow_stream`
    - `xlsx`
    - optional 4th `compression` argument (`auto`, `none`, `gzip`, `zstd`)
  - Added the built-in `xlsx` format (`system.data_formats`) for streaming worksheet input (via `calamine`) and workbook export (`FORMAT xlsx` via `rust_xlsxwriter`) with four typed settings:
    - `xlsx_sheet`
    - `xlsx_range`
    - `xlsx_header`
    - `xlsx_skip_empty_rows`
  - Added a shared pure-Rust archive layer (`coordinator_fileformat::archive`) supporting `archive :: member_glob` (with `*`, `?`, `**`, `{a,b}`, `{N..M}` expansion) and single-file auto-open across `url()`, `file()`, `s3()`, and `r2()` for:
    - `.zip`
    - `.tar`
    - `.tar.gz` / `.tgz`
    - `.tar.zst` / `.tzst`
    - `.7z`

### Fixed

- **Native TLS startup & connection reliability:**
  - Installed the `ring` crypto provider explicitly at CLI startup and in `coordinator-cli` TLS builders so `<native><tls>` servers and `tls=true` clients no longer panic when multiple `rustls` crypto provider features are present in the workspace.
- **Query engine, SQL parser, projections, and functions:**
  - Fixed `LEFT JOIN`, `RIGHT JOIN`, `FULL JOIN`, and `ASOF LEFT JOIN` on `LowCardinality(T)` columns by supporting non-nullable-to-nullable dictionary widening (`LowCardinality(T)` to `LowCardinality(Nullable(T))`) in `ColumnBuffer`.
  - Fixed `bm25()` calls nested inside `SELECT` expressions (such as `round(bm25(col, 'query'), 3)` and `bm25(col, 'query') * 2.0`) when accelerated by `ORDER BY bm25(col, 'query') DESC LIMIT N`.
  - Fixed SQL line (`--`, `//`, `# `) and block (`/* ... */`) comments appearing before or between rows in `INSERT INTO ... VALUES`.
  - Fixed SQL UDTF and stored procedure parameters passed into table functions (such as `numbers(n)`).
  - Extended `MergeColumns` `PROJECTION` definitions to support `LowCardinality` sort/group keys and `sum(Float32)` / `sum(Float64)` aggregates.
  - Fixed `map_update()` to coerce key and value types via common supertype, matching `map_concat()`.
  - Fixed `avgWeighted()` when mixing floating-point or signed values with unsigned/integer weights (such as `avgWeighted(Float64, UInt32)` VWAP queries and `BFloat16` inputs) so values are accumulated in `Float64` without integer truncation or sign wrap, and added a vectorized float group accumulator.
  - Fixed nested derived tables (`FROM (SELECT ...)`) inside `LATERAL` and correlated subqueries — both correlated (resolving outer columns and propagating `LATERAL` memoization keys) and uncorrelated (keeping `CteScan` intact inside `LateralJoin` instead of inlining base-0 CTE bodies across an outer prefix).
  - Made `groupArrayIntersect()` output order deterministic by sorting finalized elements.
  - Fixed a race condition in `MergeColumns` background mutations where an in-flight retry of a killed mutation (`KILL MUTATION`) could report a stale failure and fail subsequent mutations with `UNFINISHED`.
- **Documentation accuracy:**
  - Updated output format counts (19), query settings counts (37), `max_input_temp_file_bytes = 0` semantics, `CHECK` on `UPDATE`/`MERGE`, `{01..03}` zero-padded brace range behavior, `<connections>` in the `config.xml` map, `Date32` for `'9999-12-31'` SCD Type 2 ranges, `cityhash64(...)` in `SAMPLE BY` examples, `Memory` search index support (`full_text` and `vector_similarity`), HTTP single-statement vs transaction behavior, and SQL examples across guides.

## [0.1.20] - 2026-12-16

### Added

- **Expanded How-to Guides, new `AI, RAG & agents` category, and end-to-end `Use cases` guides (`docs/guides/`, `docs/navigation.json`):**
  - New `AI, RAG & agents` category (`docs/guides/ai-agents/`):
    - `build-a-rag-knowledge-base.mdx`
    - `long-term-memory-for-ai-agents.mdx`
    - `semantic-cache-for-llm-responses.mdx`
    - `llm-observability-costs-and-latency.mdx`
    - `evaluate-and-rerank-retrieval-quality.mdx`
  - New `Use cases` category (`docs/guides/use-cases/`):
    - `logs-and-observability.mdx`
    - `multi-tenant-saas-analytics.mdx`
    - `financial-ticks-ohlcv-and-vwap.mdx`
    - `iot-sensor-telemetry.mdx`
  - New performance, data modeling, and operations guides:
    - `docs/guides/getting-started/run-with-docker-compose.mdx`
    - `docs/guides/performance/bulk-insert-strategies.mdx`
    - `docs/guides/performance/denormalize-vs-join-and-dictionaries.mdx`
    - `docs/guides/performance/avoid-common-antipatterns.mdx`
    - `docs/guides/upserts/track-history-with-scd-type-2.mdx`
    - `docs/guides/cloud-storage/build-a-parquet-data-lake-on-s3-and-r2.mdx`
    - `docs/guides/security/sizing-and-capacity-planning.mdx`
    - `docs/guides/security/monitor-coordinatordb-with-system-tables.mdx`
- **Multi-arch release Docker images (`Dockerfile.release`):**
  - Added a `docker` job to `.github/workflows/release.yml` and a slim `Dockerfile.release` packaging prebuilt `linux/amd64` and `linux/arm64` `coordinator-db` binaries.
  - Published multi-arch images to:
    - GitHub Container Registry (`ghcr.io/coordinatordb/coordinatordb`)
    - Docker Hub (`coordinatordb/coordinatordb`)
  - Updated default configuration to run the published image in:
    - `docker-compose.yml`
    - `README.md`
    - `docs/installation.mdx`
- **Expanded mathematical functions, arithmetic operators, and statistical aggregates:**
  - Arithmetic operators (all registered in `system.sql_functions` with vectorized block paths):
    - Exponentiation: `^` and `**` (right-associative, keeping JSON `.^` sub-object paths intact; bitwise XOR remains available via `bit_xor` and its new alias `xor`)
    - Truncating integer division: `//`
  - 26 scalar math functions:
    - `e`
    - `cbrt`
    - `cot`
    - `log(x)` / `log(base, x)`
    - `exp2`
    - `expm1`
    - `log1p`
    - `hypot`
    - `erf`
    - `erfc`
    - `gamma`
    - `lgamma`
    - `factorial`
    - `binom` / `combination`
    - `gcd`
    - `lcm`
    - `even`
    - `signbit`
    - `nextafter`
    - `fdiv`
    - `fmod`
    - `div0`
    - `safe_divide`
    - `clamp`
    - `width_bucket`
    - `round_even` / `roundbankers`
  - Standard math function aliases:
    - `power`
    - `ceiling`
    - `truncate`
    - `div`
  - 13 parallel-mergeable statistical and linear-regression aggregates:
    - `product`
    - `skewness`
    - `kurtosis`
    - `kurtosis_pop`
    - `regr_count`
    - `regr_avgx`
    - `regr_avgy`
    - `regr_sxx`
    - `regr_syy`
    - `regr_sxy`
    - `regr_slope`
    - `regr_intercept`
    - `regr_r2`
  - Snake-case statistical aliases:
    - `var_pop`
    - `var_samp`
    - `variance`
    - `stddev_pop`
    - `stddev_samp`
    - `stddev`
    - `covar_pop`
    - `covar_samp`
- **Background server management (`start`, `stop`, `status`), auto-recovery watchdog supervisor, and graceful signal shutdown (`coordinator-cli/src/{daemon.rs, supervisor.rs}`):**
  - New CLI commands:
    - `coordinator-db start [--addr HOST:PORT] [--path PATH] [--config PATH] [--timeout SECONDS] [--no-watchdog | --watchdog-interval SECONDS --watchdog-failures COUNT]`
    - `coordinator-db stop [--path PATH] [--config PATH] [--timeout SECONDS] [--force]`
    - `coordinator-db status [--path PATH] [--config PATH]`
  - Watchdog supervisor behavior:
    - By default `start` spawns a detached single-threaded supervisor (`setsid`) holding an exclusive OS lock on `<data_dir>/coordinator-db.supervisor.pid`.
    - Monitors `serve` over a non-blocking internal heartbeat pipe (zero sockets, compatible with disabled HTTP, TLS, and RBAC).
    - Automatically restarts `serve` with capped exponential backoff (`1s`–`30s`) after crashes.
    - Escalates `SIGTERM` → `SIGKILL` + restart after missed heartbeats (`5s × 3 = 15s` by default).
  - Process locking and shutdown:
    - Every `serve` instance holds an exclusive OS lock on `<data_dir>/coordinator-db.pid` (dropped only after WALs and `system-head.cdb` are flushed and released).
    - Shuts down cleanly on `SIGTERM` and `SIGINT`.
    - `stop --force` kills the supervisor first (preventing respawns) and then terminates any hung `serve` via `SIGKILL`.

### Changed

- **Starter configuration templates relocated to `crates/coordinator-cli/templates/`:**
  - Moved starter templates out of the repository root into `crates/coordinator-cli/templates/` so `coordinator-db init` embeds them directly (preventing accidental root-config auto-discovery during local runs and ensuring source Docker builds always include them):
    - `config.xml`
    - `users.xml.example`
  - Updated Docker build files:
    - `Dockerfile`
    - `Dockerfile.release`
- **Client documentation focused on CLI, HTTP, and native TCP:**
  - Removed embedded Rust library client guides:
    - `docs/clients/rust.mdx`
    - `docs/guides/clients/embed-coordinatordb-in-rust.mdx`
  - Renamed `docs/guides/clients/connect-http-cli-rust.mdx` to `docs/guides/clients/connect-http-and-cli.mdx`.
  - Updated navigation and cross-links in:
    - `README.md`
    - `docs/navigation.json`
- **Consistent half-away-from-zero `round` and `^` / `//` SQL operators:**
  - Unified `round(x[, N])` across floats, decimals, and integers to break ties away from zero (`round(2.5) = 3`), moving banker's rounding (ties to even) to `round_even` / `roundbankers`.
  - Reassigned `^` from bitwise XOR to exponentiation (`pow`).
  - Reassigned `//` from C++-style line comments to truncating integer division (`int_div`).
- **Elastic License 2.0 (ELv2):**
  - Replaced Apache License 2.0 with the standard `Elastic-2.0` ([Elastic License 2.0](LICENSE)) across:
    - `LICENSE`
    - Workspace and crate `Cargo.toml` manifests (`license = "Elastic-2.0"`)
    - `Dockerfile`
    - Playground `package.json`
    - `README.md`
    - `CONTRIBUTING.md`
  - CoordinatorDB remains free to use, modify, redistribute, and embed in commercial products, while prohibiting offering it to third parties as a hosted or managed service.
  - Configured `deny.toml` (`[licenses].private = { ignore = true }`) so unpublished workspace crates are skipped while external dependencies remain restricted to permissive licenses.

### Removed

- **Knope and changesets tooling (keeping only the `rustfmt` pre-commit hook in `lefthook.yml`):**
  - `knope.toml`
  - `.changeset/`
  - `.lefthook/` release scripts
  - Release helper targets from `Makefile`

### Fixed

- **Distributed shuffle projection, Raft DDL/failover edge cases, and cluster/CI test stability:**
  - Added `materialized_register_mask` in `coordinator-plan/src/distributed.rs` so synthetic hash-partitioning projections emit default placeholders for pruned scan registers instead of reading unmaterialized slots.
  - Enforced `OnNodeError::Fail` peer reachability checks before proposing Raft DDL and stopped eagerly marking remote members as having newly created tables before async follower apply.
  - Enabled distributed DAG replica failover retries whenever remote shards have replicas.
  - Hardened cluster, metastore, object-storage end-to-end, and CI CLI tests (concurrent child pipe draining, NumPy >= 2 in CI, and flakiness fixes).
- **Clippy lint and `ORDER BY ... COLLATE` grammar:**
  - Boxed `Matcher::Contains` in `coordinator-expr` to eliminate the `clippy::large_enum_variant` warning.
  - Restored the documented `ORDER BY expr [ASC|DESC] [NULLS FIRST|LAST] [COLLATE 'locale']` grammar in `coordinator-sql`.
  - Enabled `allow-wildcard-paths` for local workspace path dependencies in `deny.toml`.

### Security

- **Dependency security advisories:**
  - Replaced the unmaintained `rustls-pemfile` crate with `rustls::pki_types::pem::PemObject` in `coordinator-cli`.
  - Upgraded crates to resolve all `cargo-deny` advisories:
    - `arrow` / `parquet` (`60.2.0`)
    - `object_store` (`0.14.3`)
    - `tantivy` (`0.27.0`)
    - `url` (`2.5.9`)
    - `serde_json` (`1.0.157`)
    - `serde` (`1.0.230`)
    - `pin-project-lite` (`0.2.19`)

## [0.1.19] - 2026-12-15

### Added

- **`int_div` and statistical random distribution SQL functions:**
  - Added `int_div(a, b)` for truncating integer division backed by `ArithmeticOp::IntDiv` (raising `ILLEGAL_DIVISION` on zero divisors or overflow).
  - Added eight pure-Rust statistical random distribution functions (supporting constant and per-row parameters plus an optional argument to prevent CSE):
    - `random_float64`
    - `random_uniform`
    - `random_normal`
    - `random_exponential`
    - `random_poisson`
    - `random_bernoulli`
    - `random_binomial`
    - `random_zipf`
  - Registered all nine functions in `system.sql_functions`, updated `docs/sql/functions/numeric.mdx`, and added statistical, signature, and end-to-end tests.

### Fixed

- **Non-deterministic scalar constant folding:** Prevented block execution from constant-folding zero-argument non-deterministic scalar functions so each row samples independently.

## [0.1.18] - 2026-12-15

### Added

- **`s3()`, `r2()`, `s3Cluster()`, and `r2Cluster()` table functions, `<connections>`, and `INSERT INTO FUNCTION`:**
  - Named external AWS S3 and Cloudflare R2 connections under `<connections>` in `config.xml` with `system.storage_connections` introspection and error code `UNKNOWN_STORAGE_CONNECTION` (`3005`).
  - SQL table functions:
    - `s3()`
    - `r2()`
    - `s3Cluster()`
    - `r2Cluster()`
  - Table function capabilities:
    - Glob matching and streaming formats with `.gz` / `.zst` compression
    - HTTP Range reads with column projection for Parquet and Arrow IPC
    - Hidden virtual columns (`_file`, `_path`, `_size`)
    - Size-balanced cluster execution
  - Streaming exports via `INSERT INTO FUNCTION` with RAII multipart abort and `SETTINGS if_not_exists = 1`.

### Security

- **SQL secret redaction:** Added automatic redaction of inline storage credentials (`secret_access_key` and `session_token`) in:
  - Server logs
  - `system.running_queries`
  - `system.client_history`

## [0.1.17] - 2026-12-14

### Added

- **Native 64-bit Roaring `Bitmap` data type:**
  - First-class `Bitmap` (`BITMAP`) data type backed by 64-bit Roaring bitmaps (`roaring::RoaringTreemap`), including copy-on-write `BitmapValue`, flat columnar `Data::Bitmaps` storage with zero-deserialization merges and wire transfers, `.cardinality` subcolumn, and `Nullable(Bitmap)`.
  - Serialization and format support:
    - Lossless Arrow IPC and Parquet support (`ARROW:extension:name = "coordinatordb.bitmap"`)
    - MessagePack and text/array codecs
  - Functions and aggregates:
    - 27 scalar bitmap functions
    - 5 aggregate functions:
      - `bitmap_agg`
      - `bitmap_union_agg` / `bitmap_union`
      - `bitmap_union_count`
      - `bitmap_intersect_agg`
      - `bitmap_xor_agg`
    - Combinators (`-State`, `-Merge`, `-If`, `-Distinct`), `SimpleAggregateFunction`, disk spill, and 2-phase distributed DAG execution.

## [0.1.16] - 2026-12-14

### Added

- **Compute-storage separation (AWS S3 / Cloudflare R2), local block cache, hot-to-cold spillover, and zero-copy replication:**
  - Added `coordinator-object-store` implementing `FileStore` over:
    - AWS S3
    - S3-compatible providers (MinIO, Ceph, Wasabi, Backblaze B2)
    - First-class Cloudflare R2 (`<type>r2</type>` with `<account_id>`, `<jurisdiction>`, `region = "auto"`, path-style addressing, and uniform multipart uploads)
  - Persistent 16-sharded local NVMe block cache (`LocalBlockCache`):
    - 1 MiB aligned chunks
    - LRU eviction and single-flight deduplication
    - HTTP Range GET coalescing
    - Write-through and CRC32C self-healing
  - Storage lifecycle and replication:
    - Ordered multi-volume `hot -> cold` storage policies with automatic background `MergeColumns` spillover
    - Remote `_meta/` manifest sync for instant cold-start recovery
    - Zero-copy shared-bucket replication (`REQUEST_REPL_BLOB_REF` and `BOOTSTRAP_KIND_MERGECOLUMNS_BLOB_REF` with primary-owned GC)
  - Introspection, commands, and error codes:
    - `system.storage_cache`
    - Real object-disk metadata in `system.storage_targets`
    - `SYSTEM DROP FILESYSTEM CACHE`
    - `SYSTEM SYNC STORAGE METADATA`
    - `OBJECT_STORAGE_ERROR` (`3003`)
    - `OBJECT_STORAGE_READ_ONLY` (`3004`)
- **Complete user documentation coverage:**
  - Architecture, storage, and operations:
    - Clustering, replication, and the embedded Raft metastore
    - Multi-stage distributed DAG queries and distributed 2PC transactions
    - `MergeColumns` `PARTITION BY` and table engines (`MergeColumns` and `Memory` settings, `TTL`, `PROJECTION`, `CODEC`)
    - Multi-disk storage policies, offline backup, and PITR recovery
  - SQL statements:
    - `CREATE DATABASE`
    - `CREATE DICTIONARY`
    - `RENAME TABLE`
    - `TRUNCATE TABLE`
    - `OPTIMIZE TABLE`
    - `EXPLAIN`
    - `EXISTS`
    - `KILL MUTATION`
    - `SYSTEM`
  - Data types:
    - `UUID`
    - `IPv4` / `IPv6`
    - `LowCardinality`
    - `Nested`
    - `Dynamic`
    - `QBit`
    - `AggregateFunction`
  - Function groups:
    - Hash and encoding functions
    - Vector and search functions
    - Table functions
    - Type conversion functions
  - Reference, APIs, and verification:
    - All 33 query settings and all 144 registered error codes
    - Embedded Rust API, HTTP SQL API, Browser Playground, native wire protocol v20, and additional file formats
    - Standardized all function reference lists to `<ParamField>` blocks and verified every page, link, and `docs/navigation.json` entry against the codebase

### Changed

- **Lazy shard enlistment for distributed transactions:**
  - Replaced eager `REQUEST_TX_BEGIN` fan-out across all remote shard primaries with lazy shard enlistment in `coordinator-cluster`.
  - `BEGIN` now opens only the local MVCC transaction and pins `Arc<TopologySnapshot>` in O(1) with zero remote RPCs.
  - Remote shard primaries enlist on demand on first statement access while replaying active `SAVEPOINT`s and honoring `SET TRANSACTION READ ONLY | READ WRITE`:
    - `INSERT` and streaming `INSERT`
    - Level 1, Level 2, and DAG `SELECT`
    - Multi-shard DML
  - Operations now act strictly on enlisted shards so offline shards never block `BEGIN` or unrelated transactions:
    - `SAVEPOINT`
    - `ROLLBACK TO` (restoring `Clean` / `Dirty` participant phases to preserve 0PC/1PC fast paths)
    - `RELEASE`
    - `SET TRANSACTION`
    - `ROLLBACK` and `COMMIT`
    - Disconnect cleanup
    - `system.distributed_transactions`

## [0.1.15] - 2026-12-14

### Added

- **Compressed columnar inter-shard transport and distributed MPP shuffle:**
  - Upgraded the native cluster streaming protocol to v17 with CRC32C-verified LZ4/Zstd/None compressed columnar `Block` frames (`STATUS_STREAM_BLOCK`), eliminating per-row `Vec<Row>` serialization and re-packing across all distributed read paths.
  - Distributed MPP execution components:
    - `ExchangeHub` with explicit state machine and spill-to-disk
    - Deterministic `SipHasher13` hash partitioning
    - Peer-to-peer `REQUEST_SHUFFLE_*` RPCs and metadata-only `REQUEST_TABLE_STATS`
  - Supported distributed operations:
    - Broadcast Join
    - Hash-Partitioned Shuffle Join (`INNER`, `LEFT`, `RIGHT`, `FULL`, `SEMI`, `ANTI` with supertype alignment and co-located `GROUP BY`)
    - Shuffle `GROUP BY`, `DISTINCT`, and `DISTINCT ON`
  - `<cluster><defaults>` and SQL `SET`/`SETTINGS` controls:
    - `distributed_join_mode`
    - `distributed_group_by_mode`
    - `cluster_compression`
    - `shuffle_broadcast_threshold_bytes`
- **Distributed ACID transactions (Presumed-Abort 2PC over Raft metastore):**
  - SQL transaction statements across multi-shard clusters:
    - `BEGIN [READ WRITE | READ ONLY]`
    - `COMMIT`
    - `ROLLBACK`
    - `SET TRANSACTION`
    - `SAVEPOINT`
    - `ROLLBACK TO SAVEPOINT`
    - `RELEASE SAVEPOINT`
  - Cluster-wide Snapshot Isolation and Read-Your-Own-Writes across:
    - Level-1 scatter/merge, multi-stage distributed DAG queries, and Level-2 scans
    - `INSERT ... VALUES`, streaming `INSERT`, and `INSERT ... SELECT`
    - `UPDATE`, `DELETE`, and `TRUNCATE`
    - Implicit atomic 2PC for multi-shard autocommit DML when `on_node_error = fail`
  - Durability, recovery, and protocol support:
    - Zero-Raft 0PC/1PC fast paths
    - Raft-recorded monotonic decisions (`MetaCommand::RecordDistributedTxDecision`, `MetaCommand::PruneDistributedTxDecision`)
    - `TxCommitLog` v2 (`CTXLOG02`) with `in_doubt_dtx` startup reconciliation
    - Cross-thread-safe `Send` prepare locks in `Memory` and `MergeColumns`
    - `ParticipantTxHub` watchdogs
    - Native protocol v20 (`REQUEST_TX_*` and `gtx_id` in DAG RPCs)
    - `system.distributed_transactions`
    - `ErrorCode::DistributedTxOutcomeUnknown` (`5012`)
- **Unified multi-stage distributed DAG planner and executor:**
  - Eliminated the Level-2 single-coordinator bottleneck via `coordinator-plan/src/distributed.rs` and `coordinator-cluster/src/dag_executor.rs` over `PlanNode::ExchangeScan` and `coordinator_storage::ExchangeSource`, removing the legacy single-hop `shuffle.rs` planner.
  - Parallelized distributed query constructs (with deterministic 64-bit `plan_fingerprint` and `catalog_version` catch-up):
    - N-way `JOIN` chains
    - `VIEW`s and materialized CTE fan-out
    - Broadcast subqueries
    - Universal two-phase `AggregatePhase::Partial -> Exchange -> Final` aggregation (including `ROLLUP`, `CUBE`, and `WITH TOTALS`)
    - Sequential multi-`PARTITION BY` `WINDOW` pipelines + `QUALIFY`
    - `DISTINCT`, `DISTINCT ON`, and `LIMIT BY`
    - Compound `SetOp`
    - Partitioned `WITH FILL`
    - Distributed Top-N `ORDER BY ... LIMIT`
  - Protocol and observability:
    - Native protocol v19 (`REQUEST_DAG_STAGE_SCATTER`, `REQUEST_DAG_STAGE_STREAM`)
    - Distributed `EXPLAIN SELECT`
    - `distributed_execution_mode` setting (`auto`, `dag`, `coordinator`)
- **Embedded Raft metastore for linearizable DDL, dynamic topology, and automatic shard failover:**
  - Core `coordinator-metastore` crate backed by `openraft 0.10`:
    - Durable CRC32C WAL segments (`FileLogStore`)
    - LZ4-compressed snapshots (`MetastoreStateMachine`)
    - Odd-quorum voter scaling (`max_voters` with automatic `Learner` members)
    - Leader-driven automatic shard failover (`ShardFailoverController`)
  - Cluster and replication integration:
    - Migrated `coordinator-cluster` to `RwLock<Arc<TopologySnapshot>>` and `MetastoreBridge` with pre-assigned canonical UUIDs and `CatalogApplier`
    - Self-healing `ReplicationService::promote_to_epoch` and `ReplicationService::demote_to_replica`
    - Native protocol v18 (`HELLO_FLAG_METASTORE`)
  - New `SYSTEM` commands:
    - `SYSTEM ADD NODE`
    - `SYSTEM REMOVE NODE`
    - `SYSTEM FAILOVER SHARD`
    - `SYSTEM STEP DOWN METASTORE`
  - Introspection and error codes:
    - `system.metastore`
    - `system.nodes.metastore_role` and `system.nodes.catalog_version`
    - `ErrorCode::UnknownNode`
    - `ErrorCode::NodeAlreadyExists`
    - `ErrorCode::NoMetastoreQuorum`
    - `ErrorCode::NotMetastoreLeader`
    - `ErrorCode::ShardFailoverInProgress`
- **Physical `PARTITION BY` for `MergeColumns`:**
  - Partitioned `<partition_id>_<min>_<max>_<level>[_<mutation>]` parts with persisted `PartPartitionMeta` (`META_VERSION = 17`).
  - Multi-partition atomic `INSERT` splitting with `max_partitions_per_insert_block` (`1126`), per-partition merges, and `part_limit`.
  - Conservative planner partition pruning with `EXPLAIN INDEXES` reporting.
  - Partition management statements:
    - `CHANGE TABLE ... DROP | DETACH | ATTACH | MOVE PARTITION`
    - `ATTACH PART`
    - `OPTIMIZE TABLE ... PARTITION ... [FINAL]` (`1127`, `1128`)
  - Atomic cross-partition `UPDATE`, MVCC transaction support, and `MergeColumnsDropPartition` replication.
  - System introspection updates in:
    - `system.table_catalog`
    - `system.column_catalog`
    - `system.data_parts`
- **100M-row SQL benchmark preset and chunked streaming CSV loader:**
  - Added `--100m` preset and underscore-separated `--rows` parsing to `benchmarks/run.sh`.
  - Replaced full-file CSV generation and whole-body RAM buffering with reusable-buffer chunked HTTP CSV streaming.
  - Skipped populating unreferenced large tables.
  - Extended HTTP request timeouts to 30 minutes and updated the benchmark `coordinator.xml` template.
- **DuckDB benchmark adapter (`--duckdb`):** Added a persistent on-disk DuckDB CLI adapter (`benchmarks/duckdb/mod.rs`) reusing `Dataset::for_each_csv_chunk` via `COPY ... FROM` with cross-database equivalence verification and side-by-side timing comparisons.
- **Community files, Docker support, and refreshed README:**
  - Added initial Apache 2.0 licensing (`LICENSE`).
  - Added community health files:
    - `SECURITY.md`
    - `CONTRIBUTING.md`
    - `CODE_OF_CONDUCT.md`
    - GitHub Issue and PR templates
  - Added multi-stage `Dockerfile`, `docker-compose.yml`, and repository social preview banner.
  - Updated `README.md` with quickstart and 1M-row SQL benchmark latencies.

### Changed

- **Unified async I/O runtime and worker pool:**
  - Migrated networking onto one shared multi-threaded Tokio async I/O runtime (`<limits><io_threads>`) and one shared bounded SQL execution worker pool (`<limits><query_workers>`):
    - Native TCP/TLS (`server.rs`, `tls.rs`)
    - HTTP and Playground (`http.rs`)
    - Inter-shard cluster RPCs (`cluster_transport.rs`)
  - Made `Connection` and `StorageSession` safely `Send` without `unsafe` or per-row hot-path locks.
  - Replaced per-client threads and thread-scoped fan-outs in `coordinator-cluster` with async `JoinSet` batches and `MultiShardStream`.
- **Streaming coordinator execution, `INSERT SELECT`/CTAS, and expanded MPP Shuffle:**
  - Eliminated coordinator-side full-result buffering via `NodeCoordinator::execute_query_stream` and streaming `GatherStream` (O(1) passthrough, O(K) k-way sorted merge, early `LIMIT` cancellation, and RAII `ShuffleStreamCleanup`).
  - Added O(1)-memory streaming distributed `INSERT ... SELECT` and CTAS (`Connection::infer_select_schema`, `Connection::open_sibling`).
  - Added shard offloading for:
    - `WINDOW (PARTITION BY ...)` + `QUALIFY`
    - `LIMIT BY`
    - `GROUPING SETS` and prefix-`ROLLUP` / `CUBE`
    - `UNION DISTINCT`, `INTERSECT`, and `EXCEPT` (`ShuffleSetOpPlan`)
- **Join-aggregate push-probe, two-stage ranked Top-N, and maskless `PREWHERE` optimizations:**
  - Added persistent morsel push-probe (`run_scan_workers`) and fused zero-allocation join-aggregation (`DenseGroups::try_ingest_fused_join_block`), improving `join_aggregate` at 100M rows from `223.15 ms` / `24.89 MiB` to `20.67 ms` / `0.06 MiB`.
  - Enabled two-stage leading-column pruning in `RankedParts` without requiring a `MinMax` index, lock-free `AtomicU64` threshold sharing, raw native-slice scanning, and 8-wide branchless `Float64` selection, improving `order_limit` at 100M rows from `38.26 ms` / `4.55 MiB` to `6.91 ms` / `0.08 MiB`.
  - Added maskless numeric `PREWHERE` (`eval_column_prewhere_selection` and `eval_block_prewhere_selection`), sequential sparse progression read-ahead, and a `512 KiB` LRU-bounded compact progression image cap, improving `filter` at 100M rows from `25.47 ms` to `13.24 ms`.
- **Vectorized `Tuple IN`, composite temporal joins, grouped moment stats, and bounded Top-N memory:**
  - Added native typed column probing for constant binary `EvalExpr::Tuple` `IN` lists and allowed column-tuple `InList` predicates in `PREWHERE`.
  - Extended `PackedJoinIndex` to `Date`, `Date32`, and `DateTime`; added `DenseJoinGrid` and `FlatPairEntry` for 2-component numeric/temporal composite joins; added native block kernels for:
    - `add_days`
    - `subtract_days`
    - `add_weeks`
    - `subtract_weeks`
    - `base64_encode`
  - Implemented `DenseUnaryStats` and `DenseBinaryStats` with in-place reuse of uniquely-owned `Float64` scratch buffers for:
    - `varPop` / `varSamp`
    - `stddevPop` / `stddevSamp`
    - `covarPop` / `covarSamp`
    - `corr`
  - Capped per-worker candidate vector reservations in `ranked_scan`, cutting `order_limit` peak tracked query memory nearly in half at 100M rows.

### Fixed

- **Hardened physical partitioning, MPP shuffle, streaming coordinator, and async networking:**
  - `PARTITION BY` crash recovery, partition ID injectivity and canonical hashing, transactional partition updates/truncates/FCW lookups, replication LSN ordering, and planner partition pruning soundness
  - `UUID` / `IPv6` shuffle hashing, wire `row_count` DoS protection, and shuffle aggregate/distinct/collation correctness
  - `GatherStream` float ordering and schema validation, and `OnNodeError::Skip` error filtering
  - Dedicated internal cluster worker lanes (eliminating 2-node deadlocks and HTTP slow-client starvation), safe stale-socket retry semantics, preserved wrapped protocol `ErrorCode`s, handshake/`HELLO` timeouts, and test compilation in `coordinator-cluster`
- **Hardened embedded Raft metastore, replication self-healing, protocol v18, and cluster routing:**
  - WAL and snapshots: monotonic WAL segment sequencing, sealed-segment corruption checks, contiguous prefix GC, 256 MiB LZ4 snapshot decompression cap, snapshot sequence persistence, `spawn_blocking` disk I/O offloading, and client write deduplication (`MetaCommand::Deduplicated`)
  - Consensus and failover: 2-node bootstrap split-brain prevention, bidirectional Raft membership reconciliation, monotonic failover clocks, leader-delegated manual failover, and strict `+1` epoch fencing
  - Auth and transport: `HELLO_FLAG_METASTORE` / `HELLO_FLAG_REPLICATION` authorization enforcement, peer frame-size caps, and single-deadline retries
  - Replication and DDL routing: `promote_to_epoch` failback/base-LSN preservation, sibling replica `applied_lsn` preservation, `gen_stop` sender cancellation, `ReplCommit` pre-publish epoch fencing, canonical UUID assignment across UUID-bearing DDLs, transient error retry in `CatalogApplier`, and routing `TRUNCATE`/`OPTIMIZE`/partition `CHANGE TABLE` outside Raft DDL history
  - Cluster scans: `local_only` catalog catch-up, pinned `TopologySnapshot` for parallel distributed scans, `local_shard_primary` visibility and placement on replicas, and Shuffle `self_config.id` addressing
- **Outer `PREWHERE` preservation in views and derived tables:** Combined `existing_prewhere` and `rewritten.prewhere` with `EvalExpr::And` in both `SortingKeyScan` branches of `inline_derived_filter` so outer `WHERE` predicates pushed into views or derived tables are never dropped.

## [0.1.14] - 2026-12-13

### Added

- **Analytical filtering, projections, `PIVOT`/`UNPIVOT`, and `SAMPLE`:**
  - SQL syntax and AST support in `coordinator-sql`:
    - `QUALIFY`
    - `LIMIT BY`
    - `DISTINCT ON`
    - `* EXCLUDE` / `* REPLACE`
    - `OFFSET ... FETCH ... WITH TIES` and `LIMIT ... WITH TIES`
    - `PIVOT` / `UNPIVOT`
    - `SAMPLE k [OFFSET m]` and `SAMPLE BY`
  - Metadata and validation:
    - `SampleKey` validation on `MergeColumns`
    - `DROP COLUMN` dependency checks (`DEPENDENT_OBJECTS_EXIST`)
    - `SHOW CREATE TABLE` round-trip
    - `system.column_catalog.used_in_sample_key` and `system.table_catalog.sample_expression`
  - Execution operators and routing:
    - `BlockDistinctOnCursor` and `BlockLimitByCursor`
    - `WITH TIES` in `ColumnSort` (with spill parity) and `BlockLimit`
    - `PIVOT` rewrite to `FILTER` aggregates and `BlockUnpivotCursor`
    - `SAMPLE` primary-key granule pruning, prepared parameter substitution, and Level-2 distributed routing
- **Analytical grouping sets, `WITH TOTALS`, and ordered aggregates:**
  - SQL constructs:
    - `GROUPING SETS`, `ROLLUP`, `CUBE`, and `GROUP BY ()`
    - `WITH ROLLUP`, `WITH CUBE`, and `WITH TOTALS`
    - `grouping(...)`
    - `agg(x ORDER BY ...)` and `WITHIN GROUP (ORDER BY ...)`
    - Ordered-set aggregates: `percentile_cont`, `percentile_disc`, and `mode`
  - Execution and memory safety:
    - Registered `ErrorCode::TooManyGroupingSets` (`1118`, `MAX_GROUPING_SETS = 64`)
    - Promoted omitted keys to `Nullable`
    - Single-pass `ingest_multi_set_block`, `OrderedAggBuffer` sorting under `MemoryTracker`/`Reservation`, and `max_group_by_memory` spill parity
- **Analytical joins, window extensions, bitwise operators, column `COLLATE`, and recursive `UNION DISTINCT`:**
  - SQL features:
    - `ASOF [LEFT] JOIN`
    - Correlated `LATERAL` subqueries and table functions
    - `[INNER | LEFT] ARRAY JOIN`
    - `RIGHT SEMI` and `RIGHT ANTI` joins
    - Window `EXCLUDE`, `IGNORE` / `RESPECT NULLS`, and negative `lag` / `lead` offsets
    - SQL bitwise operators (`&`, `|`, `^`, `~`, `<<`, `>>`)
    - Column-level ICU `COLLATE 'locale'`
    - Deduplicated `WITH RECURSIVE ... UNION DISTINCT`
  - Upgraded `Collation` to an interned 4-byte `Copy` handle backed by ICU `TextCollator` sort keys with `system.column_catalog.collation` and `CHANGE TABLE MODIFY COLUMN` support.
- **Extended SQL UDFs (`TEMPORARY FUNCTION`, SQL UDTF, and SQL UDAF):**
  - Statements:
    - `CREATE [OR REPLACE] [TEMPORARY] FUNCTION ... RETURNS TABLE (...)` (UDTF)
    - `CREATE [OR REPLACE] [TEMPORARY] FUNCTION ... RETURNS R AGGREGATE (INIT = ..., STEP = ..., MERGE = ...[, FINALIZE = ...])` (UDAF)
    - `DROP`, `SHOW CREATE`, and `EXISTS TEMPORARY FUNCTION`
  - Execution:
    - Session shadowing and transaction/savepoint rollback
    - Inline derived-table UDTF compilation (`system.source_functions`)
    - Parallel/spillable `SqlUserAggregateKernel` (`system.sql_functions` with `is_aggregate_or_window = 1`)
- **Geospatial (GIS) functions, WKT/GeoJSON codecs, and H3 hexagonal indexing:**
  - Added 44 pure-Rust built-in geospatial and H3 SQL functions in `coordinator-functions/src/geo/` backed by `geo`, `wkt`, `geojson`, and `h3o`, covering:
    - Geodesic and planar metrics
    - DE-9IM topological predicates
    - Constructive operations
    - WKT and GeoJSON codecs
    - H3 indexing with bounded output guardrails (`TOO_LARGE_ARRAY_SIZE`)
- **Materialized Views and Temporary Views:**
  - Statements:
    - `CREATE [OR REPLACE] [TEMPORARY] VIEW`
    - `CREATE [OR REPLACE] MATERIALIZED VIEW` (`TO target`, owned `.inner_id.<uuid>`, `POPULATE`, `WITH [NO] DATA`, `REFRESH EVERY | AFTER ... [OFFSET ...] [APPEND | REPLACE]`)
    - `REFRESH MATERIALIZED VIEW [CONCURRENTLY]`
    - `DROP`, `SHOW CREATE`, and `EXISTS MATERIALIZED VIEW`
    - `SYSTEM PAUSE / RESUME REFRESH`
  - Execution and observability:
    - `ErrorCode::MaterializedViewCycle` (`1120`)
    - Cascading incremental delta execution (`MAX_MV_DEPTH = 16`)
    - Atomic staging-table concurrent refresh and `MaterializedViewScheduler`
    - `system.materialized_view_refreshes`
- **Modern DML (`RETURNING`, `UPDATE ... FROM`, `DELETE ... USING`, `ON CONFLICT`, `REPLACE INTO`, `MERGE INTO`):**
  - Row-addressed `RowLocator` / `RowUpdate` mutations on both `Memory` and `MergeColumns`.
  - Supported DML constructs:
    - `INSERT ... DEFAULT VALUES`
    - `ON CONFLICT` and `REPLACE INTO`
    - `UPDATE ... FROM`
    - `DELETE ... USING`
    - `MERGE INTO`
    - `RETURNING`
  - Safety and validation:
    - `CHECK` constraint enforcement
    - `ErrorCode::ConflictTargetRequired` (`1119`)
    - `allow_unfiltered_mutations` (default `0`)
- **Prepared statements and typed bind parameters:**
  - Statements: `PREPARE`, `EXECUTE`, `DEALLOCATE [PREPARE]`
  - Typed bind parameter styles: `?`, `$1`, `:name`, `@name`, `{name:Type}`
  - Runtime and transport integration:
    - Catalog-versioned session plan caching and Rust `Connection` parameter APIs
    - Native wire protocol v16 (`REQUEST_QUERY_PARAMS`, `REQUEST_PREPARE`, `REQUEST_EXECUTE`, `REQUEST_DEALLOCATE`)
    - HTTP `param_<name>=<val>` binding
    - Cluster AST substitution and error codes `1112`–`1115`
- **Sequences, identity columns, and auto-increment:**
  - Sequence statements and functions:
    - Persistent and `TEMPORARY` sequences (`CREATE`, `CHANGE`, `DROP`, `SHOW CREATE`, `EXISTS SEQUENCE`)
    - `nextval`, `currval`, `lastval`, `setval`
  - Identity syntax:
    - `AUTO_INCREMENT`
    - `GENERATED {ALWAYS | BY DEFAULT} AS IDENTITY`
    - `SMALLSERIAL`, `SERIAL`, `BIGSERIAL`
    - `OVERRIDING {SYSTEM | USER} VALUE`
  - Persistence, replication, and errors:
    - CRC32C `SequenceStateStore` and `ReplicationEntry::SequenceAdvance` (`TAG = 6`)
    - `system.sequences`
    - `GENERATED_ALWAYS_COLUMN` (`1116`) and `SEQUENCE_EXHAUSTED` (`1117`)
- **SQL Triggers:**
  - Statements and clauses:
    - `CREATE [OR REPLACE] TRIGGER` (`BEFORE` / `AFTER`, `INSERT` / `UPDATE [OF cols]` / `DELETE`, `FOR EACH {ROW | STATEMENT}`, `WHEN`, `OLD` / `NEW`, `SET NEW.<col>`, `RETURN NULL`, `RAISE EXCEPTION`, nested DML)
    - `DROP TRIGGER`
    - `CHANGE TABLE ... ENABLE | DISABLE TRIGGER`
    - `SHOW CREATE` and `EXISTS TRIGGER`
  - Runtime and metadata:
    - `MAX_TRIGGER_DEPTH = 16` (`ErrorCode::TriggerRecursionLimit`, `1121`)
    - `system.triggers` and primary-only replication semantics
- **Stored Procedures and anonymous `DO` blocks:**
  - Statements:
    - `CREATE [OR REPLACE] PROCEDURE`
    - `DROP`, `SHOW CREATE`, and `EXISTS PROCEDURE`
    - `CALL` and anonymous `DO` blocks
  - Procedural language features:
    - Lexical variables and `SELECT ... INTO [STRICT]`
    - Control flow: `IF`, `WHILE`, `LOOP`, `FOR`, `EXIT`, `CONTINUE`, `RETURN`, `RAISE EXCEPTION`
    - `BEGIN ... EXCEPTION WHEN ...` over MVCC savepoints (`SQLSTATE`, `SQLERRM`, `SQLCODE`)
  - Runtime, security, and replication:
    - `MAX_CALL_DEPTH = 32` (`1122`, `1123`)
    - RBAC `Privilege::Execute`
    - `system.procedures` and replication bootstrap support
- **Time-series gap filling (`WITH FILL`, `INTERPOLATE`, `LOCF`), time windows, and event analytics:**
  - Gap filling: `ORDER BY ... WITH FILL [FROM] [TO] [STEP] [STALENESS] [INTERPOLATE (...)]` with `LOCF`
  - Scalar windowing functions:
    - `time_bucket`
    - `tumble_start` / `tumble_end`
    - `hop_start` / `hop_end`
  - Event-sequence and funnel aggregates:
    - `retention`
    - `window_funnel`
    - `sequence_match`
    - `sequence_count`
    - `sequence_next_node`

### Fixed

- **Storage, transactions, and catalog hardening:**
  - Preserved pre-truncate/pre-drop staged parts and merge pins across active `SAVEPOINT`s in `MergeColumns`.
  - Cleared non-dirty engine tx state in `StorageSession::end_tx` and aborted staged directories in `PreparedMergeColumnsTx::abort`.
  - Enforced fail-closed `TRANSACTION_CONFLICT` checks on concurrent autocommit `UPDATE`/`DELETE`/`MERGE` and pending mutations.
  - Fixed missing baseline errors on `CREATE TEMPORARY TABLE` inside transactions/procedures.
  - Registered `ErrorCode::NoDataFound` (`1124`) and `ErrorCode::TooManyRows` (`1125`).
  - Tracked dependent FK tables and dictionaries in `stage_rename_table_with_validation`.
  - Cleaned up staged sequence UUIDs and temporary sequences/triggers on failure or rollback.
- **Engine, procedures, MV refresh, and replication hardening:**
  - Blocked prepared `BEGIN`/`COMMIT`/`ROLLBACK` inside stored procedures and rejected unformattable embedded SQL in `CREATE PROCEDURE`.
  - Invalidated `CachedPlan` reuse under restricted `SelectAccess`.
  - Clamped `REFRESH EVERY`/`AFTER` intervals to prevent `i64` wraparound and cleaned up staging tables, internal savepoints, and handles during MV refresh.
  - Staged `DROP INDEX` replication inside transactions and dropped stale procedures in `default` on replication re-bootstrap.
- **Execution operator hardening:**
  - Maintained live key tracking for `pending_updates` in `ConflictMode::UniqueProbe`.
  - Deduplicated and sorted multi-event `FOR EACH STATEMENT` triggers in `MERGE` and `ON CONFLICT`.
  - Restored re-entrant `InsertedBatch` bindings during nested incremental MV execution.
  - Fixed multi-column `WITH FILL FROM` partition interpolation resets.
  - Passed outer rows into `LATERAL ... ON` and `ASOF JOIN` key evaluation.
  - Added deadline checks and `MemoryTracker` reservations to:
    - `ASOF JOIN`
    - `IGNORE NULLS` window navigation
    - `LATERAL` materialization
    - Ordered `DISTINCT` aggregate finalization
- **Planner and function hardening:**
  - Validated scalar arity before `UInt64` sequence binding.
  - Shifted row-dependent `DEFAULT` column indices inside row triggers and handled `DEFAULT` on `Nullable` row-dependent columns in `MERGE INSERT` and `VALUES`.
  - Preserved `ALIAS` columns for `ON CONFLICT DO UPDATE` triggers and pre-populated `SET NEW` columns for self-recursive triggers.
  - Fixed `LowCardinality(Nullable(T))` UDAF binding and aggregate `ORDER BY` collations.
  - Fixed `merge_local` sort tracking and 256-bit/`UInt128` timestamps in event aggregates.
  - Stabilized `percentile_cont` interpolation and fixed `time_bucket` integer bucketing and overflow-checked temporal alignment.
- **Cluster routing, native protocol, and workspace lints:**
  - Capped native TCP v16 query parameter counts at `65_535` and boxed `ClientStream`/`ServerStream` TLS variants.
  - Routed persistent UDAFs and sequence functions through Level-2 distributed execution and preserved `WITH` CTE clauses in distributed `INSERT ... SELECT`.
  - Guarded multi-shard routing against unsupported `IDENTITY`/`SERIAL`, `CALL`/`DO`, materialized views, and streaming `REPLACE`/`ON CONFLICT`/`RETURNING`.
  - Resolved all 262 workspace `clippy::all` warnings.

## [0.1.13] - 2026-12-11

### Added

- **Full distributed SQL execution across cluster shards:**
  - Extended Level-1 fast paths with two-stage `HAVING` pushdown over algebraic aggregates (`count`, `sum`, `min`, `max`, `avg`) and fast-path `UNION ALL`, and fixed snake_case/combinator aggregate name detection in `MergePlan`.
  - Added Level-2 universal distributed engine (`DistributedTableProvider` and `DistributedTable` pushdown for columns, primary-key `key_ranges`, and `prewhere`) enabling distributed:
    - `JOIN`
    - `WITH` / `WITH RECURSIVE`
    - Subqueries and window functions
    - `UNION` / `INTERSECT` / `EXCEPT`
    - `VIEW` expansion
    - Mixed `TEMPORARY` / `system.*` joins
    - CTAS
  - Added native protocol v15 multi-frame streaming (`REQUEST_QUERY_STREAM`, `STATUS_STREAM_HEADER`/`BATCH`/`END`) with automatic replica fallback and HTTP streaming.
- **Multi-statement ACID transactions with MVCC Snapshot Isolation:**
  - SQL transaction statements:
    - `BEGIN` / `START TRANSACTION [READ WRITE | READ ONLY]`
    - `COMMIT` and `ROLLBACK`
    - `SAVEPOINT`, `ROLLBACK TO [SAVEPOINT]`, and `RELEASE [SAVEPOINT]`
    - `SET TRANSACTION`
  - Concurrency control:
    - Non-blocking MVCC Snapshot Isolation with immediate read-your-own-writes across `MergeColumns` and `Memory`
    - First-Committer-Wins conflict checks (`TRANSACTION_CONFLICT` `1110`, `UNKNOWN_SAVEPOINT` `1111`), disjoint rebase, and FK write-skew detection
  - Durability and sessions:
    - Copy-on-write transactional DDL (`CatalogTxOverlay`) with CRC32C-verified `tx_commit.log` in `system-head.cdb`
    - `system.transactions`
    - Single-request HTTP transaction support and automatic rollback on disconnect

### Fixed

- **`FixedString` to `Variant` casting:** Preserved raw NUL padding when parsing `FixedString` text into `Variant`, matching all 25,548 golden conversion cases.
- **Storage engine seam isolation:** Moved replication and bootstrap hooks behind `StorageEngine` (`ReplicationBootstrapMode` and `EngineRegistry::engine_with_bootstrap_mode`) so `coordinator-engine` and `coordinator-cli` never reference concrete storage crates outside `coordinator-engine/src/registry.rs`.
- **Join cost short-circuiting and planner/executor tests:** Short-circuited `should_swap_join` when the left child has no cost estimate and updated schemaless outer/anti join and conditional `sum` planner tests.

## [0.1.12] - 2026-12-10

### Added

- **Native `Float16` data type (IEEE 754 binary16):**
  - Core engine and storage:
    - Type system, SQL expressions, and aggregates
    - Columnar storage (`MergeColumns` and `Memory`)
    - `to_float16*` conversion functions
    - `QBit(Float16, D)` and `vector_similarity` HNSW indexes over `Array(Float16)`
  - Format codecs:
    - Apache Arrow IPC
    - Parquet
    - NumPy (`<f2` / `>f2`)
    - Protobuf
    - MessagePack
    - CSV and TSV
    - JSON Lines
    - Binary codecs

## [0.1.11] - 2026-12-10

### Added

- **Per-shard primary-owned hybrid-log data replication:**
  - Storage replication:
    - `MergeColumns` immutable part streaming with Merge Coalescing
    - `Memory` atomic delta frames and constraint-group commits
    - Canonical UUID-preserving DDL replication
  - Replication modes and bootstrap:
    - `async` and `semi_sync` (`RPO=0`) modes
    - Online Snapshot Bootstrap with bandwidth throttling
    - Lag-aware `read_preference`
  - Operations and introspection:
    - `SYSTEM PROMOTE REPLICA` with epoch fencing
    - `SYSTEM SYNC REPLICA`, `SYSTEM PAUSE REPLICATION`, and `SYSTEM RESUME REPLICATION`
    - `system.replication_status` and extended `system.nodes` metrics
    - Wire protocol v14, XML configuration, E2E multi-node tests, and documentation

## [0.1.10] - 2026-12-10

### Added

- **Global SQL user-defined scalar functions:**
  - SQL statements:
    - `CREATE [OR REPLACE] FUNCTION [IF NOT EXISTS] name AS (params) -> expr`
    - `DROP FUNCTION [IF EXISTS] name`
    - `SHOW CREATE FUNCTION`
    - `EXISTS FUNCTION`
  - Persistence and runtime:
    - Durable `user_defined/*.sql` catalog persistence
    - `system.sql_functions` integration
    - Scoped vectorized binding and cluster DDL broadcast

## [0.1.9] - 2026-12-10

### Fixed

- **Aggregates and window classification:**
  - Detected aggregates nested inside window `OVER`/`FILTER` and query `ORDER BY` clauses when classifying whole-table aggregate queries.
  - Tracked accumulator heap memory across all block aggregate paths (`AggState::track_heap`, parallel ungrouped aggregation, and partial group merges).
  - Fixed `BlockKey::Value(Value::Null)` handling in `DistinctSet::insert_key` and returned inner empty values for non-nullable `-Null` aggregates.
  - Skipped NULLs in `uniqExact` dense accumulators and checked `holds_null()` in `argMin`/`argMax` `Float64` fast paths.
  - Returned signed `Int64` for `Date32` quantiles and fixed `quantileDeterministic` state layout.
- **Expression evaluation, functions, and types:**
  - Checked `literal_type` in `compare_const` cross-type fast paths and guarded `dense_f64`/`case_block` on `view.nulls.is_none()`.
  - Fixed array functions: `array_fold` NULL accumulator, `array_product` `Decimal` overflow, and NULL needles in `array_contains`, `index_of`, `count_equal`, and `remove`.
  - Fixed bitwise and string/format functions: `bit_shift_left`, signed right-shifts, `to_string(Bool)` block evaluation, `regex_extract` empty pattern, `format`, `printf`, `pad`, `repeat`, `position_utf8`, `random_printable_ascii`, and `random_fixed_string`.
  - Fixed temporal and TZif/POSIX `TZ` edge cases: `format_datetime`, `start_of_interval`, `date_diff` / `age`, and `DateTime -> Date` / `Date32` / `DateTime64` clamping.
  - Fixed numeric, hashing, and JSON edge cases: `Int256::MIN` vs `Float64` boundary, signed integer hashing in `cityhash64` / `uniqCombined`, and non-`String` map keys / `BFloat16` / `QBit` in `extract_json`.
- **Planner, joins, CTEs, and index pruning:**
  - Required upfront schemas on both children for `Left`/`Right`/`Full`/`Anti` `BlockHashJoin` and fixed serial unmatched-right EOF draining.
  - Fixed correlated `VALUES` subqueries, post-window `PlanNode::Expand` register relocation, and `BlockRecursiveCteScan::refill` cleanup on error.
  - Fixed `sum(CASE ...)` rewrite under nullable branches, `bind_coalesce` always-NULL arguments, non-capturing lambda rebasing, and `Step::Filter(InSubquery)` collection.
  - Disabled vector/QBit/full-text candidate rewriting inside correlated subqueries and under `NULLS FIRST`/`LIMIT 0`, and fixed QBit transposed candidate pruning.
  - Prevented MinMax false-negative pruning on `!= NaN` and fixed `FixedString` / `Enum`-vs-`String` sorting-key pruning.
  - Fixed `merge(...)` widened composite casting and `inline_derived_filter` metadata preservation.
- **Storage, merges, and recovery:**
  - Fixed `MergeColumns` aggressive `OPTIMIZE TABLE` merge selection (`Selector::allow` and `Selector::max_parts`), part mutation patches/type mismatches/TTL-expired columns, and atomic staged `INSERT` intent writes (`tmp_insert_stage_*` + `rename_new`).
  - Fixed ranked top-K late materialization (`RankedParts::cursor` and computed `DEFAULT` leading sort columns), physical row addressing when realizing `full_text` and `vector_similarity` indexes on parts with lightweight deletes, and waking mutation waiters if `sync_dir` fails after deferred publication.
  - Fixed durable `Memory` snapshots (`Persistence::last_commit`), interleaved `memory.bin` / `memory_groups.bin` recovery, batched multi-row `ON UPDATE CASCADE`, and container retirement races in `maybe_retire_empty_database`.
  - Rejected `ALIAS` reads and non-primary `ORDER BY` targets in `TTL` rules, and fixed `FOREIGN KEY` parent resolution and structural AST `RENAME COLUMN`.
- **Memory accounting, formats, cluster, and Playground:**
  - Memory accounting: exact-byte fallback in `MemoryTracker::reserve_ahead` when speculative batch-ahead fails, releasing reservations in `LimitCursor` / `BlockLimit` / `NativeArrowDecoder`, and spilling/re-partitioning on external aggregation budget exhaustion.
  - Formats and table functions: Arrow/Parquet projections, IPC `EofReader`, `UUID` endianness, CRLF CSV framing, SQL `VALUES` comments, streaming `binary_rows` compaction, `LowCardinality(Nullable(T))` NULL decoding, `generateRandom` with `Nested`, and `values(...)` single-column `Tuple`.
  - Cluster: distributed `GROUP BY` ordinals, `UInt256` / `Int256` / `Decimal` aggregate merging, CTE local-only classification, and UTF-8 truncation in node status frames.
  - Playground and HTTP: `file()` glob Playground isolation, Playground session/upload ownership & locking, `spawn_blocking` offload for Playground lifecycle, per-WebSocket `TextDecoder`, HTTP local `INSERT` byte accounting, and restoring in-flight client history rows on flush failure.

### Security

- **RBAC enforcement for distributed writes and DML:** Authorized `INSERT` (SQL and streaming `FORMAT`), `UPDATE`, `DELETE`, and `CHANGE TABLE` against the session's access policy on the coordinator before forwarding traffic to remote shards, closing an RBAC bypass on inter-node sessions.
- **Eliminated unchecked unsafe pointer read:** Replaced unchecked `unsafe` `buffer::bytes_of` in `coordinator-columns` (reachable from `ColumnView::as_bytes`) with `bytemuck::bytes_of` bounded by `bytemuck::NoUninit`.
- **Regex stack overflow protection:** Bounded recursive regex group nesting depth in `coordinator_types::Regex` at 256 levels so deeply nested SQL regex patterns return a clean compilation error instead of overflowing the server thread stack.

## [0.1.8] - 2026-12-10

### Added

- **Scalable multi-node cluster architecture (`coordinator-cluster`):**
  - Masterless object-based `<nodes>` configuration in `config.xml` with shards and per-shard `<replicas>`.
  - Per-server `<self><secret>` constant-time SHA-256 verification on `HELLO_FLAG_LOCAL_ONLY` sessions.
  - Fault tolerance and placement:
    - `<on_node_error>` (`skip` | `fail`)
    - Pluggable `INSERT` placement policies (`most_free` | `fill_local_first`) below `<max_disk_usage_percent>`
    - Automatic `SELECT` read fallback to live replicas
  - Distributed execution and observability:
    - Parallel DDL, `UPDATE`, and `DELETE` broadcast with lazy schema catch-up
    - Streaming formatted `INSERT` over native TCP and HTTP
    - Versioned `REQUEST_NODE_STATUS` and `system.nodes`

### Changed

- **Per-database `<db>-head.cdb` and `<db>-data-N.cdb` storage layout:**
  - Separated each SQL database's metadata, superblocks, checkpoint, and WAL into `<db>-head.cdb` and its table data into rolling `<db>-data-N.cdb` segments (default 1 GiB each).
  - Anchored global catalog state on `system-head.cdb`.
  - Added automatic file cleanup when a dropped database empties and updated backup/restore and recovery routing.
- **Structured `config.xml` and fail-closed `users.xml`:**
  - Reorganized `config.xml` into clear top-level sections under `<coordinator>`:
    - `<storage>` (including fixed `<storage><policies>` object parsing)
    - `<native>`
    - `<http>`
    - `<security>`
    - `<limits>`
    - `<cache>`
    - `<background>`
    - `<metrics>`
    - `<client_history>`
    - `<cluster>`
    - `<logger>`
  - Redesigned `users.xml` into object-based `<role><name>` and `<user><name>` entries with:
    - `<password_sha256>`
    - Explicit `<admin>true</admin>`
    - Fail-closed default access
    - `database.*` wildcards
    - Boolean `<system>`

## [0.1.7] - 2026-12-09

### Added

- **`coordinator-db init` command and missing-config startup hint:**
  - Added `coordinator-db init [--path DIRECTORY] [--force]` to generate starter `config.xml` and `users.xml.example` files without overwriting existing files unless `--force` is passed.
  - Added a startup log hint when `coordinator-db serve` runs on built-in defaults without a `config.xml`.

### Fixed

- **`file()` glob handling:** Fixed `file()` glob resolution when `user_files` has not been created yet.

## [0.1.6] - 2026-12-08

### Added

- **Interactive documentation components:**
  - Glossary tooltips
  - Structured parameter fields
  - Collapsible accordion sections across documentation pages

### Changed

- **Workspace formatting:** Formatted Rust source files across the workspace with `rustfmt`.

## [0.1.5] - 2026-12-08

### Added

- **Repository ignore rules:**
  - Added to `.gitignore` and untracked from Git:
    - AI agent instructions
    - Tool directories and traces
    - `/knowledge/`
    - `/plans/`
  - Updated error code registry references to `docs/operations/error-codes.mdx`.
- **Automatic changelog commit hook:** Added a `prepare-release` Lefthook `pre-commit` hook to automatically update `CHANGELOG.md` and workspace version on commit (later removed in `0.1.20`).

### Changed

- **Linux release binary glibc 2.28 compatibility:** Updated the GitHub Actions release workflow to build Linux `x86_64` and `aarch64` release binaries inside `manylinux_2_28` containers and verify no `GLIBC` symbol newer than `2.28` is linked, fixing `GLIBC_2.39 not found` errors on older Linux distributions.
- **Versionless release archive names and atomic API cleanup:**
  - Removed version tags from GitHub release archive filenames so `/releases/latest/download/coordinator-db-<target>.tar.gz` URLs stay stable across releases.
  - Replaced deprecated `Atomic::fetch_update` calls with `try_update` in `coordinator-storage-mergecolumns` and `coordinator-exec`.

### Fixed

- **Documentation intro:** Fixed introductory documentation copy.

[0.1.45]: https://github.com/coordinatordb/coordinatordb/compare/0.1.44...0.1.45
[0.1.44]: https://github.com/coordinatordb/coordinatordb/compare/0.1.43...0.1.44
[0.1.43]: https://github.com/coordinatordb/coordinatordb/compare/0.1.42...0.1.43
[0.1.42]: https://github.com/coordinatordb/coordinatordb/compare/0.1.41...0.1.42
[0.1.41]: https://github.com/coordinatordb/coordinatordb/compare/0.1.40...0.1.41
[0.1.40]: https://github.com/coordinatordb/coordinatordb/compare/0.1.39...0.1.40
[0.1.39]: https://github.com/coordinatordb/coordinatordb/compare/0.1.38...0.1.39
[0.1.38]: https://github.com/coordinatordb/coordinatordb/compare/0.1.37...0.1.38
[0.1.37]: https://github.com/coordinatordb/coordinatordb/compare/0.1.36...0.1.37
[0.1.36]: https://github.com/coordinatordb/coordinatordb/compare/0.1.35...0.1.36
[0.1.35]: https://github.com/coordinatordb/coordinatordb/compare/0.1.34...0.1.35
[0.1.34]: https://github.com/coordinatordb/coordinatordb/compare/0.1.33...0.1.34
[0.1.33]: https://github.com/coordinatordb/coordinatordb/compare/0.1.32...0.1.33
[0.1.32]: https://github.com/coordinatordb/coordinatordb/compare/0.1.31...0.1.32
[0.1.31]: https://github.com/coordinatordb/coordinatordb/compare/0.1.30...0.1.31
[0.1.30]: https://github.com/coordinatordb/coordinatordb/compare/0.1.29...0.1.30
[0.1.29]: https://github.com/coordinatordb/coordinatordb/compare/0.1.28...0.1.29
[0.1.28]: https://github.com/coordinatordb/coordinatordb/compare/0.1.27...0.1.28
[0.1.27]: https://github.com/coordinatordb/coordinatordb/compare/0.1.26...0.1.27
[0.1.26]: https://github.com/coordinatordb/coordinatordb/compare/0.1.25...0.1.26
[0.1.25]: https://github.com/coordinatordb/coordinatordb/compare/0.1.24...0.1.25
[0.1.24]: https://github.com/coordinatordb/coordinatordb/compare/0.1.23...0.1.24
[0.1.23]: https://github.com/coordinatordb/coordinatordb/compare/0.1.22...0.1.23
[0.1.22]: https://github.com/coordinatordb/coordinatordb/compare/0.1.21...0.1.22
[0.1.21]: https://github.com/coordinatordb/coordinatordb/compare/0.1.20...0.1.21
[0.1.20]: https://github.com/coordinatordb/coordinatordb/compare/0.1.19...0.1.20
[0.1.19]: https://github.com/coordinatordb/coordinatordb/compare/0.1.18...0.1.19
[0.1.18]: https://github.com/coordinatordb/coordinatordb/compare/0.1.17...0.1.18
[0.1.17]: https://github.com/coordinatordb/coordinatordb/compare/0.1.16...0.1.17
[0.1.16]: https://github.com/coordinatordb/coordinatordb/compare/0.1.8...0.1.16
[0.1.8]: https://github.com/coordinatordb/coordinatordb/compare/0.1.6...0.1.8
[0.1.6]: https://github.com/coordinatordb/coordinatordb/compare/0.1.5...0.1.6
[0.1.5]: https://github.com/coordinatordb/coordinatordb/compare/0.1.4...0.1.5
