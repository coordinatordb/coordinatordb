# Changelog
## 0.1.20 (2026-12-15)

### Fixes

#### Fix CI Clippy warning, `ORDER BY ... COLLATE` grammar consistency, and dependency security advisories

Boxed `Matcher::Contains` in `coordinator-expr` to eliminate the `clippy::large_enum_variant` warning, restored the documented `ORDER BY expr [ASC|DESC] [NULLS FIRST|LAST] [COLLATE 'locale']` grammar in `coordinator-sql`, enabled `allow-wildcard-paths` for local workspace path dependencies in `deny.toml`, replaced the unmaintained `rustls-pemfile` crate with `rustls::pki_types::pem::PemObject` in `coordinator-cli`, and upgraded `arrow`/`parquet` (`60.2.0`), `object_store` (`0.14.3`), `tantivy` (`0.27.0`), `url` (`2.5.9`), `serde_json` (`1.0.157`), `serde` (`1.0.230`), and `pin-project-lite` (`0.2.19`) to resolve all `cargo-deny` advisories.

## 0.1.19 (2026-12-15)

### Features

#### Add `int_div` and statistical random distribution SQL functions

Added `int_div(a, b)` for truncating integer division backed by `ArithmeticOp::IntDiv` (raising `ILLEGAL_DIVISION` on zero divisors or overflow) and eight pure-Rust statistical random distribution functions (`random_float64`, `random_uniform`, `random_normal`, `random_exponential`, `random_poisson`, `random_bernoulli`, `random_binomial`, and `random_zipf`) supporting both constant and per-row parameters plus an optional argument to prevent CSE. Prevented block execution from constant-folding zero-argument non-deterministic scalar functions so each row samples independently, registered all nine functions in `system.sql_functions`, updated `docs/sql/functions/numeric.mdx`, and added statistical, signature, and end-to-end tests.

## 0.1.18 (2026-12-15)

### Features

#### Add `s3()`, `r2()`, `s3Cluster()`, and `r2Cluster()` table functions, `<connections>`, and `INSERT INTO FUNCTION`

Added named external AWS S3 and Cloudflare R2 connections under `<connections>` in `config.xml` with `system.storage_connections` introspection and `UNKNOWN_STORAGE_CONNECTION` (`3005`), SQL table functions `s3()`, `r2()`, `s3Cluster()`, and `r2Cluster()` (supporting globs, streaming formats with `.gz`/`.zst`, HTTP Range reads with column projection for Parquet/Arrow IPC, hidden virtual columns `_file`/`_path`/`_size`, and size-balanced cluster execution), streaming exports via `INSERT INTO FUNCTION` with RAII multipart abort and `SETTINGS if_not_exists = 1`, and automatic SQL secret redaction in logs, `system.running_queries`, and `system.client_history`.

## 0.1.17 (2026-12-14)

### Features

#### Add native 64-bit Roaring `Bitmap` data type

Added the first-class `Bitmap` (`BITMAP`) data type backed by 64-bit Roaring bitmaps (`roaring::RoaringTreemap`), including copy-on-write `BitmapValue`, flat columnar `Data::Bitmaps` storage with zero-deserialization merges and wire transfers, `.cardinality` subcolumn, `Nullable(Bitmap)`, lossless Arrow IPC and Parquet support (`ARROW:extension:name = "coordinatordb.bitmap"`), MessagePack and text/array codecs, 27 scalar functions, and 5 aggregate functions (`bitmap_agg`, `bitmap_union_agg`/`bitmap_union`, `bitmap_union_count`, `bitmap_intersect_agg`, `bitmap_xor_agg`) with `-State`/`-Merge`/`-If`/`-Distinct`, `SimpleAggregateFunction`, disk spill, and 2-phase distributed DAG execution.

## 0.1.16 (2026-12-14)

### Features

#### Lazy shard enlistment for distributed transactions

Replaced eager `REQUEST_TX_BEGIN` fan-out across all remote shard primaries with lazy shard enlistment in `coordinator-cluster`. `BEGIN` now opens only the local MVCC transaction and pins `Arc<TopologySnapshot>` in O(1) with zero remote RPCs. Remote shard primaries enlist on demand on first statement access (`INSERT`, streaming `INSERT`, Level 1/2/DAG `SELECT`, and multi-shard DML) while replaying any active `SAVEPOINT`s and honoring `SET TRANSACTION READ ONLY | READ WRITE`. `SAVEPOINT`, `ROLLBACK TO` (restoring `Clean`/`Dirty` participant phases to preserve 0PC/1PC fast paths), `RELEASE`, `SET TRANSACTION`, `ROLLBACK`, `COMMIT`, disconnect cleanup, and `system.distributed_transactions` operate strictly on enlisted shards, so offline shards no longer block `BEGIN` or transactions that never touch them.

#### Compute-storage separation with AWS S3, Cloudflare R2, local block cache, hot-to-cold spillover, and zero-copy replication

Added the `coordinator-object-store` crate implementing `FileStore` over AWS S3, S3-compatible providers (MinIO, Ceph, Wasabi, B2), and first-class Cloudflare R2 (`<type>r2</type>` with `<account_id>`, `<jurisdiction>`, `region = "auto"`, path-style addressing, and uniform multipart uploads). Added a persistent 16-sharded local NVMe block cache (`LocalBlockCache` with 1 MiB aligned chunks, LRU eviction, single-flight deduplication, HTTP Range GET coalescing, write-through, and CRC32C self-healing), ordered multi-volume `hot -> cold` storage policies with automatic background `MergeColumns` spillover, remote `_meta/` manifest sync for instant cold-start recovery, zero-copy shared-bucket replication (`REQUEST_REPL_BLOB_REF` and `BOOTSTRAP_KIND_MERGECOLUMNS_BLOB_REF` with primary-owned GC), `system.storage_cache`, real object-disk metadata in `system.storage_targets`, `SYSTEM DROP FILESYSTEM CACHE`, `SYSTEM SYNC STORAGE METADATA`, and error codes `OBJECT_STORAGE_ERROR` (`3003`) and `OBJECT_STORAGE_READ_ONLY` (`3004`).

### Fixes

#### Complete documentation coverage across all CoordinatorDB features

Added full user documentation for clustering, replication, the embedded Raft metastore, multi-stage distributed DAG queries, distributed 2PC transactions, `MergeColumns` `PARTITION BY`, table engines (`MergeColumns` and `Memory` settings, `TTL`, `PROJECTION`, `CODEC`), multi-disk storage policies, offline backup and PITR recovery, missing SQL statements (`CREATE DATABASE`, `CREATE DICTIONARY`, `RENAME TABLE`, `TRUNCATE TABLE`, `OPTIMIZE TABLE`, `EXPLAIN`, `EXISTS`, `KILL MUTATION`, `SYSTEM`), missing data types (`UUID`, `IPv4`/`IPv6`, `LowCardinality`, `Nested`, `Dynamic`, `QBit`, `AggregateFunction`), missing function groups (hash/encoding, vector/search, table functions, type conversions), all 33 query settings, all 144 registered error codes, the embedded Rust API, HTTP SQL API, Browser Playground, native wire protocol v20, and additional file formats. Standardized all function reference lists to `<ParamField>` blocks and verified every page, link, and `docs/navigation.json` entry against the codebase.

## 0.1.15 (2026-12-14)

### Features

#### Add compressed columnar inter-shard transport and distributed MPP shuffle

Upgraded the native cluster streaming protocol to v17 with CRC32C-verified LZ4/Zstd/None compressed columnar `Block` frames (`STATUS_STREAM_BLOCK`), eliminating per-row `Vec<Row>` serialization and re-packing across all distributed read paths. Added distributed MPP execution (`ExchangeHub` with explicit state machine and spill-to-disk, deterministic `SipHasher13` hash partitioning, p2p `REQUEST_SHUFFLE_*` RPCs, and metadata-only `REQUEST_TABLE_STATS`) supporting Broadcast Join, Hash-Partitioned Shuffle Join (`INNER`/`LEFT`/`RIGHT`/`FULL`/`SEMI`/`ANTI` with supertype alignment and co-located `GROUP BY`), and Shuffle `GROUP BY`/`DISTINCT`/`DISTINCT ON`, plus `<cluster><defaults>` and SQL `SET`/`SETTINGS` controls (`distributed_join_mode`, `distributed_group_by_mode`, `cluster_compression`, `shuffle_broadcast_threshold_bytes`).

#### Distributed ACID transactions (Presumed-Abort 2PC over Raft metastore)

Implemented full crash-safe distributed ACID transactions (`BEGIN [READ WRITE | READ ONLY]`, `COMMIT`, `ROLLBACK`, `SET TRANSACTION`, `SAVEPOINT`, `ROLLBACK TO SAVEPOINT`, `RELEASE SAVEPOINT`) across multi-shard CoordinatorDB clusters with cluster-wide Snapshot Isolation and Read-Your-Own-Writes across Level-1 scatter/merge, multi-stage distributed DAG queries, Level-2 scans, `INSERT ... VALUES`, streaming `INSERT`, `INSERT ... SELECT`, `UPDATE`, `DELETE`, and `TRUNCATE`, plus implicit atomic 2PC for multi-shard autocommit DML when `on_node_error = fail`. Read-only and single-dirty-shard transactions use zero-Raft 0PC/1PC fast paths, while multi-shard dirty commits run bounded-timeout parallel `PREPARE`, record the monotonic authoritative decision in the embedded Raft metastore (`MetaCommand::{RecordDistributedTxDecision, PruneDistributedTxDecision}`), and execute idempotent Phase-3 `COMMIT` with background retries. Upgraded `TxCommitLog` to v2 (`CTXLOG02`) with `in_doubt_dtx` startup reconciliation before opening client ports, added cross-thread-safe `Send` prepare locks in `Memory` and `MergeColumns`, added `ParticipantTxHub` with idle and Raft-polling watchdogs, bumped native protocol to v20 (`REQUEST_TX_*` and `gtx_id` in DAG RPCs), added `system.distributed_transactions`, and registered `ErrorCode::DistributedTxOutcomeUnknown` (`5012`).

#### Unified multi-stage distributed DAG planner and executor

Eliminated the Level-2 single-coordinator bottleneck for complex distributed queries by introducing a unified multi-stage distributed DAG planner (`coordinator-plan/src/distributed.rs`) and wave-based cluster executor (`coordinator-cluster/src/dag_executor.rs`) over `PlanNode::ExchangeScan` and `coordinator_storage::ExchangeSource`. Complex queries — N-way `JOIN` chains (Broadcast / Hash-Partitioned with star-join co-location and deterministic `ClusterStats` join ordering), `VIEW`s, materialized CTE fan-out, uncorrelated `IN`/`EXISTS`/scalar subqueries via Broadcast, universal two-phase `AggregatePhase::Partial -> Exchange -> Final` aggregation (`write_state`/`merge_state`, including `ROLLUP`/`CUBE`/`WITH TOTALS`), sequential multi-`PARTITION BY` `WINDOW` pipelines + `QUALIFY`, `DISTINCT`/`DISTINCT ON`/`LIMIT BY`, compound `SetOp`, partitioned `WITH FILL`, and distributed Top-N `ORDER BY ... LIMIT` — now execute in parallel across shards with zero `PlanNode`/`EvalExpr` wire serialization (verified by deterministic 64-bit `plan_fingerprint` and `catalog_version` catch-up). Bumped native protocol to v19 (`REQUEST_DAG_STAGE_SCATTER`, `REQUEST_DAG_STAGE_STREAM`), added distributed `EXPLAIN SELECT`, added the `distributed_execution_mode` session setting (`auto` / `dag` / `coordinator`), and removed the legacy single-hop `shuffle.rs` planner.

#### Add embedded Raft metastore for linearizable DDL, dynamic topology, and automatic shard failover

Added a new `coordinator-metastore` crate backed by `openraft 0.10` with durable CRC32C WAL segments (`FileLogStore`), LZ4-compressed snapshots (`MetastoreStateMachine`), odd-quorum voter scaling (`max_voters` with automatic `Learner` members), and leader-driven automatic shard failover (`ShardFailoverController`). Migrated `coordinator-cluster` to an atomically swapped `RwLock<Arc<TopologySnapshot>>` and `MetastoreBridge` for linearizable cluster DDL with pre-assigned canonical UUIDs and automatic offline catch-up (`CatalogApplier`), added self-healing `ReplicationService::{promote_to_epoch, demote_to_replica}`, bumped native wire protocol to v18 (`HELLO_FLAG_METASTORE` served purely async on Tokio without touching `QueryWorkerPool`), added `SYSTEM ADD NODE` / `REMOVE NODE` / `FAILOVER SHARD` / `STEP DOWN METASTORE`, added `system.metastore` and `system.nodes.{metastore_role, catalog_version}`, and registered `ErrorCode::{UnknownNode, NodeAlreadyExists, NoMetastoreQuorum, NotMetastoreLeader, ShardFailoverInProgress}`.

#### Add physical PARTITION BY support for MergeColumns

Added full physical `PARTITION BY` partitioning for `MergeColumns` tables: partitioned `<partition_id>_<min>_<max>_<level>[_<mutation>]` parts with persisted `PartPartitionMeta` (`META_VERSION = 17`), multi-partition atomic `INSERT` splitting and `max_partitions_per_insert_block` (`1126`), per-partition merges and `part_limit`, conservative planner partition pruning with `EXPLAIN INDEXES` reporting, `CHANGE TABLE ... DROP|DETACH|ATTACH|MOVE PARTITION`, `ATTACH PART`, `OPTIMIZE TABLE ... PARTITION ... [FINAL]` (`1127`, `1128`), atomic cross-partition `UPDATE`, MVCC transaction support, `MergeColumnsDropPartition` replication, and `system.{table_catalog, column_catalog, data_parts}` introspection.

#### Unify networking and inter-shard transport on a shared async I/O runtime and worker pool

Migrated native TCP/TLS (`server.rs`, `tls.rs`), HTTP/Playground (`http.rs`), and inter-shard cluster RPCs (`cluster_transport.rs`) onto one shared multi-threaded Tokio async I/O runtime (`<limits><io_threads>`) and one shared bounded SQL execution worker pool (`<limits><query_workers>`). Made `Connection` and `StorageSession` safely `Send` without `unsafe` or per-row hot-path locks, replaced all per-client threads, disconnect polling threads, and per-shard `std::thread::scope` / `thread::Builder` fan-outs in `coordinator-cluster` with async `JoinSet` batches (`PendingBatch`) and bounded multi-shard streams (`MultiShardStream`).

#### Stream coordinator execution, INSERT SELECT/CTAS, and expand MPP Shuffle

Eliminated coordinator-side full-result buffering by adding `NodeCoordinator::execute_query_stream` across Native TCP and HTTP, replacing collected Level-1 scatter and Level-1.5 Shuffle merges with streaming `GatherStream` (O(1) passthrough, O(K) k-way sorted merge, early `LIMIT` cancellation, and RAII `ShuffleStreamCleanup`), and converting distributed `INSERT ... SELECT` and `CREATE TABLE ... AS SELECT` to O(1)-memory streaming ingestion with zero-row schema inference (`Connection::infer_select_schema`) and sibling local insert sinks (`Connection::open_sibling`). Offloaded heavy Level-2 operators — `WINDOW (PARTITION BY ...)` + `QUALIFY`, `LIMIT BY`, `GROUPING SETS` / prefix-`ROLLUP`/`CUBE` with a common key prefix, and `UNION DISTINCT` / `INTERSECT` / `EXCEPT` (`ShuffleSetOpPlan`) — onto parallel shards over `ExchangeHub`.

### Fixes

#### Accelerate join-aggregate push-probe, two-stage ranked Top-N, and maskless PREWHERE

- **Persistent morsel push-probe & fused join-aggregation (`coordinator-exec`, `coordinator-expr`, `coordinator-functions`)**: added `run_scan_workers` so `DirectJoinAggregate` pulls `ScanMorsels` directly inside persistent workers (one `DenseGroups` per worker, eliminating wave barriers, MPSC buffering, and hundreds of partial merges), added `GroupAggregate::row_counts` and `DenseGroups::try_ingest_fused_join_block` for zero-allocation single-pass `count()` + `sum`/`avg(Float64)` probes on unique consecutive/dense join tables, and skipped `note_group_first` checks once all dictionary groups have been seen (`join_aggregate` at 100M rows: `223.15 ms` / `24.89 MiB` -> `20.67 ms` / `0.06 MiB`).
- **Two-stage leading-column Top-N & lock-free numeric threshold (`coordinator-storage-mergecolumns`, `coordinator-exec`)**: enabled two-stage leading-column pruning in `RankedParts` without requiring a `MinMax` index, added lock-free `AtomicU64` threshold sharing and raw native-slice scanning (`block_numeric_native`) in `Best`, and added 8-wide branchless chunked `Float64` selection in `competitive_leading_rows` (`order_limit` at 100M rows: `38.26 ms` / `4.55 MiB` -> `6.91 ms` / `0.08 MiB`).
- **Maskless numeric `PREWHERE` & large-part progression stream cache (`coordinator-expr`, `coordinator-storage-mergecolumns`)**: added `eval_column_prewhere_selection` and `eval_block_prewhere_selection` to filter contiguous numeric slices directly into `RowSelection` without intermediate boolean byte masks, kept sequential `ReadWindow` read-ahead when `PREWHERE` hits granules frequently, added 64 KiB read-ahead for sequential sparse progression reads, and raised the LRU-bounded compact progression image cap from `8 KiB` to `512 KiB` for merged multi-million-row parts (`filter` at 100M rows: `25.47 ms` -> `13.24 ms`).

#### Add 100M-row SQL benchmark preset and chunked streaming CSV loader

Added a `--100m` preset (`100,000,000` rows over the seven core SQL scenarios by default, or any scenarios chosen via `--scenario`) and underscore-separated `--rows` parsing (such as `100_000_000`) to `benchmarks/run.sh`. Replaced full-file CSV generation and whole-body RAM buffering with reusable-buffer chunked HTTP CSV streaming (`1,000,000` rows per chunk for `events`, `250,000` rows per chunk for `wide_events`), skipped populating unreferenced large tables, extended HTTP request timeouts to 30 minutes for 100M-row workloads, and updated the isolated benchmark `coordinator.xml` template to nest `<data_dir>` under `<storage>` and listener settings under `<native>`.

#### Add DuckDB benchmark adapter (--duckdb)

Added a persistent on-disk DuckDB CLI adapter (`benchmarks/duckdb/mod.rs`) enabled via `--duckdb` in `./benchmarks/run.sh`. Reuses the exact same chunked canonical CSV generator (`Dataset::for_each_csv_chunk`) via `COPY ... FROM`, verifies result equivalence across all participating databases, and prints side-by-side timing comparisons in the benchmark tables and JSON reports.

#### Add Apache 2.0 license, community files, Docker support, and refreshed README

Added Apache 2.0 licensing (`LICENSE` and workspace package metadata), community health files (`SECURITY.md`, `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`) and GitHub Issue/PR templates, multi-stage `Dockerfile` and `docker-compose.yml`, a `1280x640` repository social preview banner, and an updated `README.md` with a 30-second quickstart, full feature highlights, and 1M-row SQL benchmark latencies.

#### Harden physical partitioning, MPP shuffle, streaming coordinator, and async networking

Fixed high-severity bugs identified during workspace code review across `PARTITION BY` crash recovery, partition ID injectivity and canonical hashing, transactional partition updates/truncates/FCW lookups, replication LSN ordering, planner partition pruning soundness, `UUID`/`IPv6` shuffle hashing, wire `row_count` DoS protection, shuffle aggregate/distinct/collation correctness, `GatherStream` float ordering and schema validation, `OnNodeError::Skip` error filtering, dedicated internal cluster worker lanes to eliminate 2-node deadlocks and HTTP slow-client starvation, safe stale-socket retry semantics, preserved wrapped protocol `ErrorCode`s, handshake/HELLO timeouts, and test compilation in `coordinator-cluster`.

#### Harden embedded Raft metastore, replication self-healing, protocol v18, and cluster routing

Fixed critical and high-severity issues found during workspace code review across `coordinator-metastore`, `coordinator-replication`, `coordinator-cluster`, and `coordinator-cli`: monotonic WAL segment sequencing, sealed-segment corruption checks, contiguous prefix GC, 256 MiB LZ4 snapshot decompression cap, snapshot sequence persistence, `spawn_blocking` disk I/O offloading, client write deduplication (`MetaCommand::Deduplicated`), 2-node bootstrap split-brain prevention, bidirectional Raft membership reconciliation, monotonic failover clocks and leader-delegated manual failover, strict `+1` epoch fencing, `HELLO_FLAG_METASTORE`/`HELLO_FLAG_REPLICATION` authorization enforcement, peer frame-size caps and single-deadline retries, `promote_to_epoch` failback/base-LSN preservation, sibling replica `applied_lsn` preservation, `gen_stop` sender cancellation, `ReplCommit` pre-publish epoch fencing, canonical UUID assignment across all UUID-bearing DDLs, transient error retry in `CatalogApplier`, `TRUNCATE`/`OPTIMIZE`/partition `CHANGE TABLE` routing outside Raft DDL history, `local_only` catalog catch-up, pinned `TopologySnapshot` for parallel distributed scans, `local_shard_primary` visibility and placement on replicas, and Shuffle `self_config.id` addressing.

#### Preserve outer PREWHERE predicates when inlining filters into views and derived tables

- **Fix `inline_derived_filter` `PREWHERE` clobbering (`coordinator-plan`)**: combine `existing_prewhere` and newly pushed `rewritten.prewhere` with `EvalExpr::And` in both `SortingKeyScan` branches of `inline_derived_filter` instead of overwriting `rewritten.prewhere` with `existing_prewhere`, preventing outer `WHERE` predicates pushed into views or derived tables from being dropped.

#### Vectorize tuple IN, composite Date/DateTime joins, moment stats, and reduce Top-N memory

- **Vectorized `Tuple IN (...)` & `PREWHERE` (`coordinator-expr`, `coordinator-plan`)**: added native typed column probing for constant binary `EvalExpr::Tuple` `IN` lists (checking fixed-width integer keys before touching string bytes, avoiding per-row `Value::Tuple` allocations and string clones) and allowed column-tuple `InList` predicates in `PREWHERE`.
- **Dense composite-key join indexing & vectorized `add_days`/`base64_encode` (`coordinator-exec`, `coordinator-functions`, `coordinator-columns`)**: extended `PackedJoinIndex` to support `Date`, `Date32`, and `DateTime` keys, added a zero-hash 2D direct index (`DenseJoinGrid`) and inline `[u64; 2]` sharded hash tables (`FlatPairEntry`) for 2-component numeric/temporal composite joins, and added native block kernels for `add_days`/`subtract_days`/`add_weeks`/`subtract_weeks` and `base64_encode`.
- **Dense grouped moment statistics & in-place `Float64` buffer reuse (`coordinator-functions`, `coordinator-expr`, `coordinator-columns`)**: implemented `DenseUnaryStats` and `DenseBinaryStats` (`GroupAggregate`) for `varPop`/`varSamp`/`stddevPop`/`stddevSamp`/`covarPop`/`covarSamp`/`corr`, plus in-place reuse of uniquely-owned `Float64` scratch buffers in binary float arithmetic and `abs(Float64)`.
- **Bounded per-lane Top-N candidate memory (`coordinator-exec`)**: capped per-worker candidate vector reservations in `ranked_scan` to the trim threshold and tightened cutoffs inside the first morsel, cutting `order_limit` peak tracked query memory nearly in half at 100M rows while speeding up small Top-N queries.

## 0.1.14 (2026-12-13)

### Features

#### Analytical filtering, projections, `PIVOT`/`UNPIVOT`, and `SAMPLE`

Added analytical SQL filtering, projection, relational reshaping, and deterministic table sampling across the SQL parser, catalog, planner, block executor, system tables, and cluster router:

- **SQL syntax, AST & formatting (`coordinator-sql`):** Added non-reserved keywords `QUALIFY`, `FETCH`, `NEXT`, `ONLY`, `PIVOT`, `UNPIVOT`, `INCLUDE`, and `SAMPLE`; extended `SelectCore::Query` with `qualify`, `limit_by`, `Distinct::On`, `StarModifiers` (`EXCLUDE`/`REPLACE` on `*` and `t.*`), `Limit::with_ties` (including SQL-standard `OFFSET ... FETCH FIRST|NEXT [n] ROW|ROWS {ONLY | WITH TIES}`), `TableOrSubquery::{Pivot, Unpivot}`, table `SAMPLE k [OFFSET m]`, and `StorageClause::sample_by`.
- **Catalog, storage & system tables (`coordinator-catalog`, `coordinator-storage`, `coordinator-system`):** Added `SampleKey` validation on `MergeColumns` (`UInt8`/`UInt16`/`UInt32`/`UInt64` stored-column expressions), `DROP COLUMN` dependency checks (`DEPENDENT_OBJECTS_EXIST`), `SHOW CREATE TABLE` round-trip, and live `system.column_catalog.used_in_sample_key` / `system.table_catalog.sample_expression`.
- **Planner, block execution & cluster routing (`coordinator-plan`, `coordinator-exec`, `coordinator-cluster`, `coordinator-engine`):** Implemented `QUALIFY` (`Filter` after `Window`), `PlanNode::DistinctOn` (`BlockDistinctOnCursor`), `PlanNode::LimitBy` (`BlockLimitByCursor`), `WITH TIES` in `ColumnSort` (including spill parity) and `BlockLimit`/`LimitCursor`, wildcard `EXCLUDE`/`REPLACE`, `PIVOT` (rewritten to `FILTER`-backed aggregates), `PlanNode::Unpivot` (`BlockUnpivotCursor` with `Arc` column sharing and `least_supertype` coercion), `SAMPLE` primary-key granule pruning, prepared-statement parameter substitution, and Level-2 distributed cluster routing.

#### Analytical grouping sets, `WITH TOTALS`, and ordered aggregates

Added multi-level analytical grouping (`GROUPING SETS`, `ROLLUP`, `CUBE`, `GROUP BY ()`, `WITH ROLLUP`, `WITH CUBE`, `WITH TOTALS`, and `grouping(...)`) alongside per-group `ORDER BY` inside aggregate functions (`agg(x ORDER BY ...)` and `WITHIN GROUP (ORDER BY ...)`) and ordered-set aggregates (`percentile_cont`, `percentile_disc`, `mode`):

- **SQL syntax, AST & formatting (`coordinator-sql`):** Added non-reserved keywords `ROLLUP`, `CUBE`, `GROUPING`, `SETS`, `TOTALS`, and `WITHIN`; extended `SelectCore::Query` with `GroupingElement` and `GroupByModifiers`; extended `Expr::Function` with `order_by` and `within_group` (updating iterative `Drop` traversal and canonical SQL formatting).
- **Planner, binder & functions (`coordinator-types`, `coordinator-expr`, `coordinator-functions`, `coordinator-plan`):** Registered `ErrorCode::TooManyGroupingSets` (`1118`) and enforced `MAX_GROUPING_SETS = 64` during grouping-set expansion; promoted keys omitted by any set to `Nullable`; emitted internal `__grouping_id: UInt64` for vectorized `GroupingLookup` (`grouping(...)`) in `SELECT`, `HAVING`, `ORDER BY`, and post-aggregate window functions; added `AggregateCall::order_by` and registered `percentile_cont`, `percentile_disc`, and `mode`.
- **Single-pass block execution, external spill & cluster routing (`coordinator-exec`, `coordinator-cluster`):** Implemented single-pass `ingest_multi_set_block`, empty grouping-set emission on empty inputs, trailing `WITH TOTALS` row bypassing `HAVING`, per-group `OrderedAggBuffer` sorting with `MemoryTracker`/`Reservation` accounting and post-sort `DISTINCT`, full `max_group_by_memory` spill parity in `external.rs`, and Level-2 distributed cluster routing.

#### Analytical joins, window extensions, bitwise operators, column `COLLATE`, and recursive `UNION DISTINCT`

Added `ASOF [LEFT] JOIN`, correlated `LATERAL` subqueries and table functions, `[INNER | LEFT] ARRAY JOIN`, `RIGHT SEMI` / `RIGHT ANTI` joins, window `EXCLUDE` and `IGNORE/RESPECT NULLS`, negative `lag`/`lead` offsets, SQL bitwise operators (`&`, `|`, `^`, `~`, `<<`, `>>`), column-level ICU `COLLATE 'locale'`, and deduplicated `WITH RECURSIVE ... UNION DISTINCT`:

- **SQL syntax, AST & formatting (`coordinator-sql`):** Added non-reserved keywords `ARRAY`, `ASOF`, `LATERAL`, and `RESPECT`; added bitwise tokens/operators (`&`, `|`, `^`, `~`, `<<`, `>>`) preserving JSON `.^` sub-object access; added `JoinKind::{RightSemi, RightAnti, Asof, AsofLeft}`, `ArrayJoin`, `TableOrSubquery::{Subquery, TableFunction}::lateral`, `WindowFrame::exclude`, `Expr::Function::null_treatment`, and `ColumnConstraintKind::Collate`.
- **Collation, catalog & system tables (`coordinator-types`, `coordinator-collation`, `coordinator-catalog`, `coordinator-system`, `coordinator-storage-mergecolumns`):** Upgraded `Collation` to an interned 4-byte `Copy` handle backed by ICU `TextCollator` sort keys; added `ColumnDef::collation` with type/locale validation, `SHOW CREATE TABLE` round-trip, `CHANGE TABLE MODIFY COLUMN` support, and `system.column_catalog.collation`; guarded `MergeColumns` string-cycle prewhere bounds on binary collation.
- **Planner, block executor & cluster routing (`coordinator-plan`, `coordinator-exec`, `coordinator-cluster`):** Implemented `BlockAsofJoinCursor`/`AsofJoinCursor`, `PlanNode::LateralJoin` (`BlockLateralJoinCursor`/`LateralJoinCursor` with bounded `Reservation`-tracked memoization), multi-column `[LEFT] ARRAY JOIN` on `PlanNode::Expand` with unaliased shadowing, `RIGHT SEMI`/`RIGHT ANTI` in `MembershipJoin` and `BlockHashJoin`, multi-segment `Frame` with `EXCLUDE` and `IGNORE/RESPECT NULLS` + negative `lag`/`lead` offsets, column-level `COLLATE` inheritance with `BlockKey::SortKey`, `Reservation`-tracked deduplication in `BlockRecursiveCteScan`/`RecursiveGen` for `UNION DISTINCT`, and cluster pushdown/routing integration.

#### Extended SQL UDFs (`TEMPORARY FUNCTION`, SQL UDTF, and SQL UDAF)

Added session-temporary SQL functions, SQL user-defined table-valued functions (UDTFs), and SQL user-defined aggregate functions (UDAFs) across the SQL parser, catalog, planner, function engine, system tables, replication bootstrap, and cluster router:

- **SQL syntax & formatting (`coordinator-sql`):** Extended `CREATE [OR REPLACE] [TEMPORARY] FUNCTION [IF NOT EXISTS]` with typed `RETURNS TABLE (c1 R1, ...) AS $$ SELECT ... $$` (UDTF) and `RETURNS R AGGREGATE (INIT = ..., STEP = ..., MERGE = ...[, FINALIZE = ...])` (UDAF) forms, plus `DROP TEMPORARY FUNCTION`, `SHOW CREATE TEMPORARY FUNCTION`, and `EXISTS TEMPORARY FUNCTION` with lossless dollar-quote round-trip formatting.
- **Catalog, transactions & replication (`coordinator-catalog`, `coordinator-engine`):** Extended `UserFunctionDef` with `UserFunctionKind::{Scalar, Table, Aggregate}`, added `TemporaryCatalog::functions` with session shadowing, connection isolation, transaction/savepoint rollback, and `reset_for_request` cleanup, and ordered persistent UDTFs after tables/views during replica online bootstrap.
- **SQL UDTF & UDAF execution (`coordinator-functions`, `coordinator-plan`, `coordinator-system`, `coordinator-cluster`):** Compiled SQL UDTFs in `compile/from.rs` as inline parameterized derived tables with predicate/column pushdown and `LATERAL` support (`system.source_functions`); implemented `SqlUserAggregateFunction` / `SqlUserAggregateKernel` over `EvalExpr` with fixpoint state-type inference, SQL `NULL`-skipping semantics, parallel multi-threaded aggregation (`merges_in_any_order = true`), binary state spill/merge, window `OVER (...)` support (`system.sql_functions` with `is_aggregate_or_window = 1`), and Level-2 cluster routing.

#### Geospatial (GIS) functions, WKT/GeoJSON codecs, and H3 hexagonal indexing

Added 44 pure-Rust built-in geospatial and H3 hexagonal indexing SQL functions in `coordinator-functions/src/geo/` backed by `geo`, `wkt`, `geojson`, and `h3o` (zero C dependencies, single binary):

- **Core `GeoScalar` adapter & converter (`geo/mod.rs`, `geo/convert.rs`):** Preserves exact `DataType::Geo(GeoKind)` identity during binding (keeping `Ring`, `LineString`, and `MultiPoint` distinct and binding `Geometry` in O(1)), supports uncast coordinate tuples and nested arrays, validates finite coordinates, and handles `Nullable`, `LowCardinality`, `Nothing`, `Variant`, and `Dynamic` wrappers.
- **Distances, metrics & predicates (`geo/metrics.rs`, `geo/predicates.rs`):** Added `geo_distance`, `great_circle_distance`, `great_circle_angle` (both 4-arg `(lon1, lat1, lon2, lat2)` and 2-arg `(p1, p2)`), `st_distance`, `st_area`/`polygon_area`, `st_perimeter`/`polygon_perimeter`, `st_length`, `point_in_polygon` (including hole rings), `point_in_ellipses`, OGC DE-9IM predicates (`st_contains`, `st_within`, `st_intersects`, `st_disjoint`, `st_touches`), `st_is_valid`, and `st_is_empty`.
- **Constructive ops, WKT/GeoJSON & H3 (`geo/constructive.rs`, `geo/formats.rs`, `geo/h3.rs`):** Added `st_x`, `st_y`, `st_centroid`, `st_envelope`, `st_convex_hull`/`polygon_convex_hull`, `st_intersection`/`polygons_intersection`, `st_union`/`polygons_union`, `st_difference`, `st_simplify`, `st_num_points`, `st_geometry_type`, `st_geom_from_wkt`, `st_as_wkt`, `st_geom_from_geojson`, `st_as_geojson`, and H3 functions (`h3_lat_lng_to_cell`, `h3_cell_to_lat_lng`, `h3_cell_to_parent`, `h3_cell_to_children`, `h3_grid_disk`, `h3_grid_distance`, `h3_resolution`, `h3_is_valid`) with bounded output guardrails (`TOO_LARGE_ARRAY_SIZE`) and full `system.sql_functions` catalog metadata.

#### Materialized Views & Temporary Views

Added full Phase 6 materialized views and temporary views across `coordinator-types`, `coordinator-sql`, `coordinator-catalog`, `coordinator-plan`, `coordinator-exec`, `coordinator-system`, `coordinator-engine`, and `coordinator-cluster`:

- **SQL syntax & error code:** Added `CREATE [OR REPLACE] [TEMPORARY] VIEW`, `CREATE [OR REPLACE] MATERIALIZED VIEW` (`TO target`, owned `.inner_id.<uuid>` storage clause, `POPULATE`, `WITH [NO] DATA`, `REFRESH EVERY | AFTER ... [OFFSET ...] [APPEND | REPLACE]`), `REFRESH MATERIALIZED VIEW [CONCURRENTLY] [WITH [NO] DATA]`, `DROP [TEMPORARY] VIEW`, `DROP MATERIALIZED VIEW [SYNC]`, `SHOW CREATE MATERIALIZED VIEW`, `EXISTS MATERIALIZED VIEW`, `SYSTEM PAUSE / RESUME REFRESH`, and `ErrorCode::MaterializedViewCycle` (`1120`).
- **Catalog, transactions & replication:** Added `MaterializedViewDef` with hidden `.inner_id.<uuid>` lifecycle management, `incremental_mvs_by_source` reverse index, `TemporaryCatalog::views`, full `CatalogTxOverlay` + `SAVEPOINT` + 3PC commit support, and dependency-ordered `BootstrapCatalogExport`.
- **Incremental & refreshable execution:** Added `PlanNode::InsertedBatch` + `BlockInsertedBatch` (native `BlockCursor`), cascading incremental delta execution inside the caller's statement and transaction with cycle & `MAX_MV_DEPTH = 16` checks, atomic staging-table swap for concurrent refreshes, periodic `MaterializedViewScheduler` (`Weak` refs, paused on replicas), `system.materialized_view_refreshes`, and populated `destination_*`, `dependent_*`, and `definer_name` columns in `system.table_catalog`.

#### Modern DML (`RETURNING`, `UPDATE ... FROM`, `DELETE ... USING`, `ON CONFLICT`, `REPLACE INTO`, `MERGE INTO`)

Added full Phase 5 modern SQL DML across `coordinator-types`, `coordinator-sql`, `coordinator-storage`, `coordinator-storage-memory`, `coordinator-storage-mergecolumns`, `coordinator-plan`, `coordinator-exec`, `coordinator-engine`, and `coordinator-cluster`:

- **Row-addressed storage contract (`coordinator-storage*`):** Added `RowLocator`, `RowUpdate`, `ScanRequest::include_row_locator`, and synchronous `StorageTable::{stage_row_deletes, stage_row_updates, probe_unique_key}` on both `Memory` (in-place block updates with `UNIQUE`/`FOREIGN KEY` cascades and MVCC tx overlay) and `MergeColumns` (sparse column patches for non-key columns, atomic delete + append for sorting-key columns, crash-safe `PendingInsert`, MVCC tx overlay, and replication).
- **SQL syntax, planner, and executor:** Added `INSERT ... DEFAULT VALUES`, `ON CONFLICT [(cols)] DO NOTHING | DO UPDATE SET ... [WHERE ...]`, `REPLACE [INTO]`, `UPDATE [[AS] alias] SET ... [FROM ...] [WHERE ...] [RETURNING ...]`, `DELETE FROM ... [[AS] alias] [USING ...] [WHERE ...] [RETURNING ...]`, and `MERGE INTO ... USING ... ON ... WHEN [NOT] MATCHED [BY TARGET|SOURCE] [AND ...] THEN ... [RETURNING ...]` via `PlanNode::{Update, Delete, Merge}` and extended `PlanNode::Insert`, with mandatory `CHECK` constraint enforcement, correlated subquery support, `PREPARE`/`EXECUTE` parameter binding, and `ErrorCode::ConflictTargetRequired` (`1119`).
- **Safety and cluster guardrails:** Added `allow_unfiltered_mutations` (default `0`) to require `WHERE` on `UPDATE`/`DELETE` unless explicitly enabled via `SET` or `SETTINGS`, and added `ErrorCode::UnsupportedFeature` guardrails in `coordinator-cluster` for cross-shard modern DML.

#### Prepared statements and typed bind parameters

Added SQL prepared statements (`PREPARE`, `EXECUTE`, `DEALLOCATE [PREPARE]`) and typed query bind parameters (`?`, `$1`, `:name`, `@name`, `{name:Type}`) across SQL parsing, planning, session execution, the Rust API, native TCP protocol v16, HTTP `param_*` query parameters, and cluster routing:

- **SQL & planner integration:** Added `PREPARE name [(types...)] AS stmt`, `EXECUTE name [(args...)]`, `DEALLOCATE [PREPARE] { name | ALL }`, and `Expr::Param` binding directly into typed `EvalExpr::Literal` nodes so constant folding, primary-key range pruning, and `LIMIT`/`OFFSET` Top-N optimizations work identically to literal queries while eliminating SQL injection.
- **Session-local plan caching & invalidation:** Added per-session `PreparedStmt` storage with catalog-versioned compiled plan caching that transparently recompiles after DDL changes (`CHANGE TABLE` / `CREATE` / `DROP`), clears on `reset_for_request` / session drop, and integrates with multi-statement MVCC transactions (`BEGIN`/`SAVEPOINT`/`READ ONLY`).
- **Transports, Rust API & cluster:** Added `ParamValue`, `QueryParams`, and `Connection::{prepare, prepare_typed, execute_prepared, execute_prepared_params, deallocate, deallocate_all, query_with_params, query_with_named_params, query_with_query_params, query_stream_with_params, ...}`, native wire protocol v16 frames (`REQUEST_QUERY_PARAMS`, `REQUEST_PREPARE`, `REQUEST_EXECUTE`, `REQUEST_DEALLOCATE`), HTTP `param_<name>=<val>` parameter binding, coordinator-side AST parameter substitution for cluster routing, and error codes `1112`–`1115`.

#### Sequences, identity columns, and auto-increment

Added persistent and session-scoped `TEMPORARY` sequences (`Int16`, `Int32`, `Int64`, `UInt64`), SQL sequence functions (`nextval`, `currval`, `lastval`, `setval`), column-level `AUTO_INCREMENT`, `GENERATED {ALWAYS | BY DEFAULT} AS IDENTITY`, `SMALLSERIAL`/`SERIAL`/`BIGSERIAL` aliases, `INSERT ... OVERRIDING {SYSTEM | USER} VALUE`, `system.sequences`, and replication support:

- **SQL syntax, planner & functions:** Added `CREATE [TEMPORARY] SEQUENCE`, `CHANGE SEQUENCE` (strictly `CHANGE SEQUENCE`, no `ALTER SEQUENCE`), `DROP [TEMPORARY] SEQUENCE`, `SHOW CREATE SEQUENCE`, `EXISTS SEQUENCE`, `AUTO_INCREMENT`, `GENERATED {ALWAYS | BY DEFAULT} AS IDENTITY`, `SMALLSERIAL`/`SERIAL`/`BIGSERIAL`, `DEFAULT` cells in `INSERT ... VALUES`, and `INSERT ... OVERRIDING {SYSTEM | USER} VALUE`. Registered nondeterministic `nextval`, `currval`, `lastval`, and `setval` with per-session `currval`/`lastval` state cleared in `reset_for_request` and `Drop`, plus `READ ONLY` transaction and replica write guards.
- **Catalog & persistent cache allocator:** Stored sequence definitions in `metadata/<db>/sequences/<name>.sql` with transactional DDL (`CatalogTxOverlay`, savepoints, 3PC) and cascading cleanup of owned sequences on `DROP TABLE`, `CHANGE TABLE ... DROP COLUMN`, and `DROP DATABASE`. Added thread-safe `SequenceStateStore` (`store/<3hex>/<uuid>/state.bin`, CRC32C) with `CACHE`-block checkpointing and non-transactional `nextval` durability across `ROLLBACK` and restarts.
- **Replication, `system.sequences`, cluster & error codes:** Added `ReplicationEntry::SequenceAdvance` (`TAG = 6`), sequence export/apply in `BootstrapCatalogExport`, `system.sequences`, cluster routing (`LocalOnly` for temporary sequences, `UNSUPPORTED_FEATURE` for clustered persistent sequence DDL), and error codes `GENERATED_ALWAYS_COLUMN` (`1116`) and `SEQUENCE_EXHAUSTED` (`1117`).

#### SQL Triggers (`CREATE TRIGGER`, `BEFORE`/`AFTER`, `system.triggers`)

Added native SQL table triggers across `coordinator-types`, `coordinator-sql`, `coordinator-catalog`, `coordinator-system`, `coordinator-plan`, `coordinator-storage`, `coordinator-exec`, `coordinator-engine`, `coordinator-cluster`, and `coordinator-cli`:

- **SQL syntax, AST & formatting (`coordinator-sql`):** Added `CREATE [OR REPLACE] TRIGGER [IF NOT EXISTS] name {BEFORE | AFTER} {INSERT | UPDATE [OF cols] | DELETE} [OR ...] ON table [FOR EACH {ROW | STATEMENT}] [WHEN (cond)] [ENABLED | DISABLED] [EXECUTE] {BEGIN ... END | $$ ... $$ | action}`, `DROP TRIGGER [IF EXISTS] name ON table`, `CHANGE TABLE ... ENABLE | DISABLE TRIGGER {name | ALL}`, `SHOW CREATE TRIGGER`, `EXISTS TRIGGER`, multi-statement trigger body tokenization (`BEGIN ... END`, `IF ... ELSIF ... ELSE ... END IF`, `SET NEW.<col> = expr`, `RETURN NULL`, `RETURN`, `RAISE EXCEPTION`, nested `INSERT`/`UPDATE`/`DELETE`/`MERGE`), and canonical round-trip formatting.
- **Catalog persistence, transactions & `system.triggers` (`coordinator-catalog`, `coordinator-system`, `coordinator-types`):** Stored persistent triggers in `metadata/<db>/triggers/<name>.sql` with a deterministic alphabetical `triggers_by_table` index, session-local triggers on `TEMPORARY` tables, full `CatalogTxOverlay` / `SAVEPOINT` / 3PC crash-recovery support, `RENAME TABLE` trigger preservation with cross-database collision checks, `DROP TABLE` / `DROP DATABASE` cascading cleanup, `DROP COLUMN` dependency checks (`DEPENDENT_OBJECTS_EXIST`) for `UPDATE OF` columns, `system.triggers`, and `ErrorCode::TriggerRecursionLimit` (`1121`).
- **Planner, executor, engine, cluster & replication (`coordinator-plan`, `coordinator-storage`, `coordinator-exec`, `coordinator-engine`, `coordinator-cluster`, `coordinator-cli`):** Compiled triggers into deduplicated `Plan::triggers` slots with `OLD`/`NEW` register layouts, `SET NEW` sparse-patch propagation for `MergeColumns`, `CHECK` and generated-column recomputation without double-advancing `IDENTITY`/`nextval`, full `INSERT`/`ON CONFLICT`/`REPLACE`/`UPDATE`/`DELETE`/`MERGE`/`PREPARE`/`EXECUTE` hooks, implicit MVCC transactions (autocommit) and internal statement savepoints (explicit `BEGIN`), `MAX_TRIGGER_DEPTH = 16` runtime recursion enforcement, primary-only execution under replication (`suppress_replication`), `BootstrapCatalogExport::triggers` wire encoding, and cluster DDL routing.

#### Stored Procedures & Anonymous `DO` Blocks (`CREATE PROCEDURE`, `CALL`, `DO`, `system.procedures`)

Added native procedural SQL stored procedures and anonymous `DO` blocks across `coordinator-types`, `coordinator-sql`, `coordinator-catalog`, `coordinator-system`, `coordinator-plan`, `coordinator-exec`, `coordinator-engine`, `coordinator-cluster`, and `coordinator-cli`:

- **SQL syntax, AST & formatting (`coordinator-sql`):** Added `CREATE [OR REPLACE] PROCEDURE [IF NOT EXISTS] [db.]name([IN|OUT|INOUT] p T [= default], ...) AS {BEGIN ... END | $$ ... $$}`, `DROP PROCEDURE [IF EXISTS] [db.]name`, `SHOW CREATE PROCEDURE`, `EXISTS PROCEDURE`, `CALL [db.]name(...)`, `DO {$$ ... $$ | [DECLARE ...] BEGIN ... END}`, `:=` and `..` tokens, `SELECT ... INTO [STRICT]`, `DECLARE`, `SET`, `IF`/`ELSIF`/`ELSE`, `WHILE`, `LOOP`, `FOR` range (`REVERSE`, `BY`) and query (`FOR rec IN (SELECT ...)`), labeled `EXIT`/`CONTINUE`, `RETURN`, `RAISE EXCEPTION`, `BEGIN ... EXCEPTION WHEN ... THEN ... END`, and lossless canonical formatting.
- **Catalog persistence, transactions & `system.procedures` (`coordinator-catalog`, `coordinator-system`, `coordinator-types`):** Persisted procedures in `metadata/<db>/procedures/<name>.sql` with full `CatalogTxOverlay` / `SAVEPOINT` / 3PC crash-recovery support, `DROP DATABASE` cascade, `system.procedures`, `QueryParams::resolve_bare_identifiers` / `lookup_bare`, `ErrorCode::ProcedureRecursionLimit` (`1122`), and `ErrorCode::ProcedureException` (`1123`).
- **Interpreter, RBAC, replication & cluster (`coordinator-plan`, `coordinator-engine`, `coordinator-cluster`, `coordinator-cli`):** Implemented `crates/coordinator-engine/src/procedure.rs` with lexical scopes, typed `QueryParams` variable binding, MVCC implicit transactions and `SAVEPOINT` / `ROLLBACK TO SAVEPOINT` exception blocks (exposing `SQLSTATE`, `SQLERRM`, `SQLCODE`, never catching `QueryWasCancelled`/`TimeoutExceeded`), `MAX_CALL_DEPTH = 32`, per-iteration deadline/cancellation checks, `PREPARE`/`EXECUTE` support for `CALL`, RBAC `Privilege::Execute` (`<execute>` in `users.xml`), `BootstrapCatalogExport::procedures` replication, and cluster DDL broadcast.

#### Time-Series Gap Filling (`WITH FILL`, `INTERPOLATE`, `LOCF`), Time Windows, and Event Analytics

Added full Phase 4B time-series and event-sequence analytics across `coordinator-types`, `coordinator-sql`, `coordinator-functions`, `coordinator-plan`, `coordinator-exec`, `coordinator-engine`, and `coordinator-cluster`:

- **`ORDER BY ... WITH FILL` + `INTERPOLATE` + `LOCF`:** Added non-reserved keywords (`FILL`, `STEP`, `STALENESS`, `INTERPOLATE`, `LOCF`), AST/parser/formatter support, prepared bind parameter substitution, `PlanNode::Fill`, native streaming `BlockFillCursor` + `FillRowCursor` (`ops/fill.rs`), leading partition-prefix isolation, nested multi-column `WITH FILL`, `STALENESS` horizon cutoffs, `LOCF` (Last Observation Carried Forward across `NULL`s), and Level 2 distributed routing.
- **Time-window scalar functions (`datetime/windows.rs`):** Added case-insensitive `time_bucket` (supporting `INTERVAL`, interval strings, integers, arbitrary `origin` before or after `ts`, and time zones), `tumble_start`, `tumble_end`, `hop_start`, and `hop_end`.
- **Event-sequence and funnel aggregates (`agg/event.rs`):** Added case-insensitive `retention`, `window_funnel` (`strict_deduplication`, `strict_order`, `strict_increase`, `strict_once`), `sequence_match`, `sequence_count` (`(?N)`, `.`, `.*`, `(?t op X)`), and `sequence_next_node` (`forward`/`backward`, `head`/`tail`/`first_match`/`last_match`) with mergeable binary states, full combinator support, `AGGREGATE_SPELLINGS`, and `system.sql_functions` catalog metadata.

### Fixes

#### Code review hardening across storage, transactions, execution, planner, functions, and cluster routing

Fixed substantial correctness, panic, memory-accounting, RBAC, and cluster-routing issues identified during workspace code review:

- **Storage, transactions & catalog (`coordinator-storage`, `coordinator-storage-mergecolumns`, `coordinator-storage-memory`, `coordinator-catalog`, `coordinator-types`):** Preserved pre-truncate/pre-drop staged parts and merge pins across active `SAVEPOINT`s in `MergeColumns` to prevent out-of-bounds panics on `ROLLBACK TO SAVEPOINT`; cleared non-dirty engine tx state in `StorageSession::end_tx` and hidden/rolled-back staged directories in `PreparedMergeColumnsTx::abort`; enforced fail-closed `TRANSACTION_CONFLICT` checks on concurrent autocommit `UPDATE`/`DELETE`/`MERGE` and pending mutations; fixed missing baseline errors on `CREATE TEMPORARY TABLE` DML/DDL inside explicit transactions and procedural blocks; registered `ErrorCode::NoDataFound` (`1124`) and `ErrorCode::TooManyRows` (`1125`); tracked dependent FK tables and dictionaries in `stage_rename_table_with_validation`; and cleaned up staged sequence UUIDs and temporary sequences/triggers on failure or rollback.
- **Engine, procedures, MV refresh & replication (`coordinator-engine`, `coordinator-sql`):** Blocked prepared `BEGIN`/`COMMIT`/`ROLLBACK` execution inside stored procedures; rejected unformattable embedded SQL statements in `CREATE PROCEDURE` instead of falling back to `SELECT 1`; invalidated and gated `CachedPlan` reuse under restricted `SelectAccess`; clamped `REFRESH EVERY`/`AFTER` intervals to prevent `i64` wraparound loops; cleaned up staging tables, internal savepoints, and statement handles during MV refresh; staged `DROP INDEX` replication inside transactions; and dropped stale procedures in `default` on replication re-bootstrap.
- **Execution operators (`coordinator-exec`):** Maintained live key tracking for `pending_updates` in `ConflictMode::UniqueProbe`; deduplicated and sorted multi-event `FOR EACH STATEMENT` triggers in `MERGE` and `ON CONFLICT`; restored re-entrant `InsertedBatch` bindings during nested incremental MV execution; fixed multi-column `WITH FILL FROM` partition interpolation resets; passed outer rows into `LATERAL ... ON` and `ASOF JOIN` key evaluation; and added deadline checks and `MemoryTracker` reservations to `ASOF JOIN`, `IGNORE NULLS` window navigation, `LATERAL` materialization, and ordered `DISTINCT` aggregate finalization.
- **Planner & functions (`coordinator-plan`, `coordinator-functions`):** Validated scalar arity before `UInt64` sequence binding (preventing `setval` panics); shifted row-dependent `DEFAULT` column indices inside row triggers; handled `DEFAULT` on `Nullable` row-dependent columns in `MERGE INSERT` and `VALUES`; kept `ALIAS` columns alive for `ON CONFLICT DO UPDATE` triggers and pre-populated `SET NEW` columns for self-recursive triggers; fixed `LowCardinality(Nullable(T))` UDAF binding and aggregate `ORDER BY` collations; fixed `merge_local` sort tracking and 256-bit/`UInt128` timestamp handling in event aggregates; stabilized `percentile_cont` interpolation; and fixed `time_bucket` integer bucketing and overflow-checked temporal alignment.
- **Cluster routing, native protocol & workspace lints (`coordinator-cluster`, `coordinator-cli`, workspace):** Capped native TCP v16 query parameter counts at `65_535`; boxed `ClientStream`/`ServerStream` TLS variants; routed persistent UDAFs and sequence functions through Level-2 distributed execution; preserved `WITH` CTE clauses in distributed `INSERT ... SELECT`; guarded multi-shard cluster routing against unsupported `IDENTITY`/`SERIAL`, `CALL`/`DO`, materialized views, and streaming `REPLACE`/`ON CONFLICT`/`RETURNING`; and resolved all 262 workspace `clippy::all` warnings.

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
