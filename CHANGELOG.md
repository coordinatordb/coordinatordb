# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- **Multi-arch release Docker images (`Dockerfile.release`):** Added a `docker` job to `.github/workflows/release.yml` and a slim `Dockerfile.release` packaging prebuilt `linux/amd64` and `linux/arm64` `coordinator-db` binaries into multi-arch images published to GitHub Container Registry (`ghcr.io/coordinatordb/coordinatordb`) and Docker Hub (`coordinatordb/coordinatordb`), and updated `docker-compose.yml`, `README.md`, and `docs/installation.mdx` to run the published image by default.
- **Expanded mathematical functions, arithmetic operators, and statistical aggregates:** Added SQL exponentiation (`^`, `**`, right-associative) and truncating integer division (`//`) operators (with bitwise XOR available via `bit_xor` and its new alias `xor`, while keeping JSON `.^` sub-object paths intact). Added 26 scalar math functions (`e`, `cbrt`, `cot`, `log(x)` / `log(base, x)`, `exp2`, `expm1`, `log1p`, `hypot`, `erf`, `erfc`, `gamma`, `lgamma`, `factorial`, `binom`/`combination`, `gcd`, `lcm`, `even`, `signbit`, `nextafter`, `fdiv`, `fmod`, `div0`, `safe_divide`, `clamp`, `width_bucket`, `round_even`/`roundbankers`) plus standard aliases (`power`, `ceiling`, `truncate`, `div`). Added 13 parallel-mergeable statistical and linear-regression aggregates (`product`, `skewness`, `kurtosis`, `kurtosis_pop`, `regr_count`, `regr_avgx`, `regr_avgy`, `regr_sxx`, `regr_syy`, `regr_sxy`, `regr_slope`, `regr_intercept`, `regr_r2`) and snake_case statistical aliases (`var_pop`, `var_samp`, `variance`, `stddev_pop`, `stddev_samp`, `stddev`, `covar_pop`, `covar_samp`), all registered in `system.sql_functions` with vectorized block paths.
- **Background server management (`start`, `stop`, `status`), auto-recovery watchdog supervisor, and graceful signal shutdown:** Added `coordinator-db start [--addr HOST:PORT] [--path PATH] [--config PATH] [--timeout SECONDS] [--no-watchdog | --watchdog-interval SECONDS --watchdog-failures COUNT]`, `coordinator-db stop [--path PATH] [--config PATH] [--timeout SECONDS] [--force]`, and `coordinator-db status [--path PATH] [--config PATH]` in `coordinator-cli/src/{daemon.rs, supervisor.rs}`. By default `start` spawns a detached single-threaded supervisor (`setsid`) holding an exclusive OS lock on `<data_dir>/coordinator-db.supervisor.pid` that monitors `serve` over a non-blocking internal heartbeat pipe (zero sockets, compatible with disabled HTTP, TLS, and RBAC), automatically restarting `serve` with capped exponential backoff (`1s`–`30s`) after crashes and escalating `SIGTERM` → `SIGKILL` + restart after missed heartbeats (`5s × 3 = 15s` by default). Every `serve` instance holds an exclusive OS lock on `<data_dir>/coordinator-db.pid` (dropped only after WALs and `system-head.cdb` are flushed and released) and shuts down cleanly on `SIGTERM`/`SIGINT`; `stop --force` kills the supervisor first (preventing respawns) and then terminates any hung `serve` via `SIGKILL`.

### Changed

- **Starter configuration templates relocated to `crates/coordinator-cli/templates/`:** Moved starter `config.xml` and `users.xml.example` out of the repository root into `crates/coordinator-cli/templates/` so `coordinator-db init` embeds them directly from inside `coordinator-cli` (preventing accidental root-config auto-discovery during local runs and ensuring source Docker builds always include the templates), and updated `Dockerfile` and `Dockerfile.release`.
- **Client documentation focused on CLI, HTTP, and native TCP:** Removed the embedded Rust library client guides (`docs/clients/rust.mdx` and `docs/guides/clients/embed-coordinatordb-in-rust.mdx`), renamed `docs/guides/clients/connect-http-cli-rust.mdx` to `docs/guides/clients/connect-http-and-cli.mdx`, and updated `README.md`, `docs/navigation.json`, and cross-links accordingly.
- **Consistent half-away-from-zero `round` and `^` / `//` SQL operators:** Unified `round(x[, N])` across floats, decimals, and integers to break ties away from zero (`round(2.5) = 3`), moving banker's rounding (ties to even) to `round_even` / `roundbankers`. Reassigned `^` from bitwise XOR to exponentiation (`pow`) and `//` from C++-style line comments to truncating integer division (`int_div`).

### Fixed

- **Distributed shuffle projection, Raft DDL/failover edge cases, and cluster/CI test stability:** Added `materialized_register_mask` in `coordinator-plan/src/distributed.rs` so synthetic hash-partitioning projections emit default placeholders for pruned scan registers instead of reading unmaterialized slots; enforced `OnNodeError::Fail` peer reachability checks before proposing Raft DDL and stopped eagerly marking remote members as having newly created tables before async follower apply; enabled distributed DAG replica failover retries whenever remote shards have replicas; and hardened cluster, metastore, object-storage end-to-end, and CI CLI tests (concurrent child pipe draining, NumPy >= 2 in CI, and flakiness fixes).

## [0.1.20] - 2026-12-16

### Changed

- **Elastic License 2.0 (ELv2):** Replaced Apache License 2.0 with the standard `Elastic-2.0` ([Elastic License 2.0](LICENSE)) across `LICENSE`, workspace and crate `Cargo.toml` manifests (`license = "Elastic-2.0"`), `Dockerfile`, Playground `package.json`, `README.md`, and `CONTRIBUTING.md`. CoordinatorDB remains free to use, modify, redistribute, and embed in commercial products, while prohibiting offering it to third parties as a hosted or managed service. Configured `deny.toml` (`[licenses].private = { ignore = true }`) so unpublished workspace crates are skipped while external dependencies remain restricted to permissive licenses.

### Removed

- **Knope and changesets tooling:** Removed `knope.toml`, `.changeset/`, `.lefthook/` release scripts, and release helper targets from `Makefile`, keeping only the `rustfmt` pre-commit hook in `lefthook.yml`.

### Fixed

- **Clippy lint and `ORDER BY ... COLLATE` grammar:** Boxed `Matcher::Contains` in `coordinator-expr` to eliminate the `clippy::large_enum_variant` warning, restored the documented `ORDER BY expr [ASC|DESC] [NULLS FIRST|LAST] [COLLATE 'locale']` grammar in `coordinator-sql`, and enabled `allow-wildcard-paths` for local workspace path dependencies in `deny.toml`.

### Security

- **Dependency security advisories:** Replaced the unmaintained `rustls-pemfile` crate with `rustls::pki_types::pem::PemObject` in `coordinator-cli`, and upgraded `arrow`/`parquet` (`60.2.0`), `object_store` (`0.14.3`), `tantivy` (`0.27.0`), `url` (`2.5.9`), `serde_json` (`1.0.157`), `serde` (`1.0.230`), and `pin-project-lite` (`0.2.19`) to resolve all `cargo-deny` advisories.

## [0.1.19] - 2026-12-15

### Added

- **`int_div` and statistical random distribution SQL functions:** Added `int_div(a, b)` for truncating integer division backed by `ArithmeticOp::IntDiv` (raising `ILLEGAL_DIVISION` on zero divisors or overflow) and eight pure-Rust statistical random distribution functions (`random_float64`, `random_uniform`, `random_normal`, `random_exponential`, `random_poisson`, `random_bernoulli`, `random_binomial`, and `random_zipf`) supporting both constant and per-row parameters plus an optional argument to prevent CSE. Registered all nine functions in `system.sql_functions`, updated `docs/sql/functions/numeric.mdx`, and added statistical, signature, and end-to-end tests.

### Fixed

- **Non-deterministic scalar constant folding:** Prevented block execution from constant-folding zero-argument non-deterministic scalar functions so each row samples independently.

## [0.1.18] - 2026-12-15

### Added

- **`s3()`, `r2()`, `s3Cluster()`, and `r2Cluster()` table functions, `<connections>`, and `INSERT INTO FUNCTION`:** Added named external AWS S3 and Cloudflare R2 connections under `<connections>` in `config.xml` with `system.storage_connections` introspection and `UNKNOWN_STORAGE_CONNECTION` (`3005`), SQL table functions `s3()`, `r2()`, `s3Cluster()`, and `r2Cluster()` (supporting globs, streaming formats with `.gz`/`.zst`, HTTP Range reads with column projection for Parquet/Arrow IPC, hidden virtual columns `_file`/`_path`/`_size`, and size-balanced cluster execution), and streaming exports via `INSERT INTO FUNCTION` with RAII multipart abort and `SETTINGS if_not_exists = 1`.

### Security

- **SQL secret redaction:** Added automatic redaction of inline storage credentials (`secret_access_key`, `session_token`) in logs, `system.running_queries`, and `system.client_history`.

## [0.1.17] - 2026-12-14

### Added

- **Native 64-bit Roaring `Bitmap` data type:** Added the first-class `Bitmap` (`BITMAP`) data type backed by 64-bit Roaring bitmaps (`roaring::RoaringTreemap`), including copy-on-write `BitmapValue`, flat columnar `Data::Bitmaps` storage with zero-deserialization merges and wire transfers, `.cardinality` subcolumn, `Nullable(Bitmap)`, lossless Arrow IPC and Parquet support (`ARROW:extension:name = "coordinatordb.bitmap"`), MessagePack and text/array codecs, 27 scalar functions, and 5 aggregate functions (`bitmap_agg`, `bitmap_union_agg`/`bitmap_union`, `bitmap_union_count`, `bitmap_intersect_agg`, `bitmap_xor_agg`) with `-State`/`-Merge`/`-If`/`-Distinct`, `SimpleAggregateFunction`, disk spill, and 2-phase distributed DAG execution.

## [0.1.16] - 2026-12-14

### Added

- **Compute-storage separation (AWS S3 / Cloudflare R2), local block cache, hot-to-cold spillover, and zero-copy replication:** Added the `coordinator-object-store` crate implementing `FileStore` over AWS S3, S3-compatible providers (MinIO, Ceph, Wasabi, B2), and first-class Cloudflare R2 (`<type>r2</type>` with `<account_id>`, `<jurisdiction>`, `region = "auto"`, path-style addressing, and uniform multipart uploads). Added a persistent 16-sharded local NVMe block cache (`LocalBlockCache` with 1 MiB aligned chunks, LRU eviction, single-flight deduplication, HTTP Range GET coalescing, write-through, and CRC32C self-healing), ordered multi-volume `hot -> cold` storage policies with automatic background `MergeColumns` spillover, remote `_meta/` manifest sync for instant cold-start recovery, zero-copy shared-bucket replication (`REQUEST_REPL_BLOB_REF` and `BOOTSTRAP_KIND_MERGECOLUMNS_BLOB_REF` with primary-owned GC), `system.storage_cache`, real object-disk metadata in `system.storage_targets`, `SYSTEM DROP FILESYSTEM CACHE`, `SYSTEM SYNC STORAGE METADATA`, and error codes `OBJECT_STORAGE_ERROR` (`3003`) and `OBJECT_STORAGE_READ_ONLY` (`3004`).
- **Complete user documentation coverage:** Added full documentation for clustering, replication, the embedded Raft metastore, multi-stage distributed DAG queries, distributed 2PC transactions, `MergeColumns` `PARTITION BY`, table engines (`MergeColumns` and `Memory` settings, `TTL`, `PROJECTION`, `CODEC`), multi-disk storage policies, offline backup and PITR recovery, missing SQL statements (`CREATE DATABASE`, `CREATE DICTIONARY`, `RENAME TABLE`, `TRUNCATE TABLE`, `OPTIMIZE TABLE`, `EXPLAIN`, `EXISTS`, `KILL MUTATION`, `SYSTEM`), missing data types (`UUID`, `IPv4`/`IPv6`, `LowCardinality`, `Nested`, `Dynamic`, `QBit`, `AggregateFunction`), missing function groups (hash/encoding, vector/search, table functions, type conversions), all 33 query settings, all 144 registered error codes, the embedded Rust API, HTTP SQL API, Browser Playground, native wire protocol v20, and additional file formats. Standardized all function reference lists to `<ParamField>` blocks and verified every page, link, and `docs/navigation.json` entry against the codebase.

### Changed

- **Lazy shard enlistment for distributed transactions:** Replaced eager `REQUEST_TX_BEGIN` fan-out across all remote shard primaries with lazy shard enlistment in `coordinator-cluster`. `BEGIN` now opens only the local MVCC transaction and pins `Arc<TopologySnapshot>` in O(1) with zero remote RPCs. Remote shard primaries enlist on demand on first statement access (`INSERT`, streaming `INSERT`, Level 1/2/DAG `SELECT`, and multi-shard DML) while replaying any active `SAVEPOINT`s and honoring `SET TRANSACTION READ ONLY | READ WRITE`. `SAVEPOINT`, `ROLLBACK TO` (restoring `Clean`/`Dirty` participant phases to preserve 0PC/1PC fast paths), `RELEASE`, `SET TRANSACTION`, `ROLLBACK`, `COMMIT`, disconnect cleanup, and `system.distributed_transactions` operate strictly on enlisted shards, so offline shards no longer block `BEGIN` or transactions that never touch them.

## [0.1.15] - 2026-12-14

### Added

- **Compressed columnar inter-shard transport and distributed MPP shuffle:** Upgraded the native cluster streaming protocol to v17 with CRC32C-verified LZ4/Zstd/None compressed columnar `Block` frames (`STATUS_STREAM_BLOCK`), eliminating per-row `Vec<Row>` serialization and re-packing across all distributed read paths. Added distributed MPP execution (`ExchangeHub` with explicit state machine and spill-to-disk, deterministic `SipHasher13` hash partitioning, p2p `REQUEST_SHUFFLE_*` RPCs, and metadata-only `REQUEST_TABLE_STATS`) supporting Broadcast Join, Hash-Partitioned Shuffle Join (`INNER`/`LEFT`/`RIGHT`/`FULL`/`SEMI`/`ANTI` with supertype alignment and co-located `GROUP BY`), and Shuffle `GROUP BY`/`DISTINCT`/`DISTINCT ON`, plus `<cluster><defaults>` and SQL `SET`/`SETTINGS` controls (`distributed_join_mode`, `distributed_group_by_mode`, `cluster_compression`, `shuffle_broadcast_threshold_bytes`).
- **Distributed ACID transactions (Presumed-Abort 2PC over Raft metastore):** Implemented crash-safe distributed ACID transactions (`BEGIN [READ WRITE | READ ONLY]`, `COMMIT`, `ROLLBACK`, `SET TRANSACTION`, `SAVEPOINT`, `ROLLBACK TO SAVEPOINT`, `RELEASE SAVEPOINT`) across multi-shard clusters with cluster-wide Snapshot Isolation and Read-Your-Own-Writes across Level-1 scatter/merge, multi-stage distributed DAG queries, Level-2 scans, `INSERT ... VALUES`, streaming `INSERT`, `INSERT ... SELECT`, `UPDATE`, `DELETE`, and `TRUNCATE`, plus implicit atomic 2PC for multi-shard autocommit DML when `on_node_error = fail`. Added zero-Raft 0PC/1PC fast paths, Raft-recorded monotonic decisions (`MetaCommand::{RecordDistributedTxDecision, PruneDistributedTxDecision}`), `TxCommitLog` v2 (`CTXLOG02`) with `in_doubt_dtx` startup reconciliation, cross-thread-safe `Send` prepare locks in `Memory` and `MergeColumns`, `ParticipantTxHub` watchdogs, native protocol v20 (`REQUEST_TX_*` and `gtx_id` in DAG RPCs), `system.distributed_transactions`, and `ErrorCode::DistributedTxOutcomeUnknown` (`5012`).
- **Unified multi-stage distributed DAG planner and executor:** Eliminated the Level-2 single-coordinator bottleneck for complex distributed queries via a unified multi-stage distributed DAG planner (`coordinator-plan/src/distributed.rs`) and wave-based cluster executor (`coordinator-cluster/src/dag_executor.rs`) over `PlanNode::ExchangeScan` and `coordinator_storage::ExchangeSource`. Parallelized N-way `JOIN` chains, `VIEW`s, materialized CTE fan-out, Broadcast subqueries, universal two-phase `AggregatePhase::Partial -> Exchange -> Final` aggregation (including `ROLLUP`/`CUBE`/`WITH TOTALS`), sequential multi-`PARTITION BY` `WINDOW` pipelines + `QUALIFY`, `DISTINCT`/`DISTINCT ON`/`LIMIT BY`, compound `SetOp`, partitioned `WITH FILL`, and distributed Top-N `ORDER BY ... LIMIT` with deterministic 64-bit `plan_fingerprint` and `catalog_version` catch-up. Bumped native protocol to v19 (`REQUEST_DAG_STAGE_SCATTER`, `REQUEST_DAG_STAGE_STREAM`), added distributed `EXPLAIN SELECT` and `distributed_execution_mode` (`auto`/`dag`/`coordinator`), and removed the legacy single-hop `shuffle.rs` planner.
- **Embedded Raft metastore for linearizable DDL, dynamic topology, and automatic shard failover:** Added `coordinator-metastore` backed by `openraft 0.10` with durable CRC32C WAL segments (`FileLogStore`), LZ4-compressed snapshots (`MetastoreStateMachine`), odd-quorum voter scaling (`max_voters` with automatic `Learner` members), and leader-driven automatic shard failover (`ShardFailoverController`). Migrated `coordinator-cluster` to `RwLock<Arc<TopologySnapshot>>` and `MetastoreBridge` with pre-assigned canonical UUIDs and `CatalogApplier`, added self-healing `ReplicationService::{promote_to_epoch, demote_to_replica}`, bumped native protocol to v18 (`HELLO_FLAG_METASTORE`), added `SYSTEM ADD NODE` / `REMOVE NODE` / `FAILOVER SHARD` / `STEP DOWN METASTORE`, `system.metastore`, `system.nodes.{metastore_role, catalog_version}`, and `ErrorCode::{UnknownNode, NodeAlreadyExists, NoMetastoreQuorum, NotMetastoreLeader, ShardFailoverInProgress}`.
- **Physical `PARTITION BY` for `MergeColumns`:** Added partitioned `<partition_id>_<min>_<max>_<level>[_<mutation>]` parts with persisted `PartPartitionMeta` (`META_VERSION = 17`), multi-partition atomic `INSERT` splitting and `max_partitions_per_insert_block` (`1126`), per-partition merges and `part_limit`, conservative planner partition pruning with `EXPLAIN INDEXES` reporting, `CHANGE TABLE ... DROP|DETACH|ATTACH|MOVE PARTITION`, `ATTACH PART`, `OPTIMIZE TABLE ... PARTITION ... [FINAL]` (`1127`, `1128`), atomic cross-partition `UPDATE`, MVCC transaction support, `MergeColumnsDropPartition` replication, and `system.{table_catalog, column_catalog, data_parts}` introspection.
- **100M-row SQL benchmark preset and chunked streaming CSV loader:** Added a `--100m` preset and underscore-separated `--rows` parsing to `benchmarks/run.sh`, replaced full-file CSV generation and whole-body RAM buffering with reusable-buffer chunked HTTP CSV streaming, skipped populating unreferenced large tables, extended HTTP request timeouts to 30 minutes, and updated the benchmark `coordinator.xml` template.
- **DuckDB benchmark adapter (`--duckdb`):** Added a persistent on-disk DuckDB CLI adapter (`benchmarks/duckdb/mod.rs`) reusing `Dataset::for_each_csv_chunk` via `COPY ... FROM` with cross-database equivalence verification and side-by-side timing comparisons.
- **Community files, Docker support, and refreshed README:** Added initial Apache 2.0 licensing (`LICENSE`), community health files (`SECURITY.md`, `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`), GitHub Issue/PR templates, multi-stage `Dockerfile` and `docker-compose.yml`, repository social preview banner, and an updated `README.md` with quickstart and 1M-row SQL benchmark latencies.

### Changed

- **Unified async I/O runtime and worker pool:** Migrated native TCP/TLS (`server.rs`, `tls.rs`), HTTP/Playground (`http.rs`), and inter-shard cluster RPCs (`cluster_transport.rs`) onto one shared multi-threaded Tokio async I/O runtime (`<limits><io_threads>`) and one shared bounded SQL execution worker pool (`<limits><query_workers>`). Made `Connection` and `StorageSession` safely `Send` without `unsafe` or per-row hot-path locks and replaced per-client threads and thread-scoped fan-outs in `coordinator-cluster` with async `JoinSet` batches and `MultiShardStream`.
- **Streaming coordinator execution, `INSERT SELECT`/CTAS, and expanded MPP Shuffle:** Eliminated coordinator-side full-result buffering via `NodeCoordinator::execute_query_stream`, streaming `GatherStream` (O(1) passthrough, O(K) k-way sorted merge, early `LIMIT` cancellation, and RAII `ShuffleStreamCleanup`), O(1)-memory streaming distributed `INSERT ... SELECT` and CTAS (`Connection::infer_select_schema`, `Connection::open_sibling`), and shard offloading for `WINDOW (PARTITION BY ...)` + `QUALIFY`, `LIMIT BY`, `GROUPING SETS` / prefix-`ROLLUP`/`CUBE`, and `UNION DISTINCT` / `INTERSECT` / `EXCEPT` (`ShuffleSetOpPlan`).
- **Join-aggregate push-probe, two-stage ranked Top-N, and maskless `PREWHERE` optimizations:**
  - Added persistent morsel push-probe (`run_scan_workers`) and fused zero-allocation join-aggregation (`DenseGroups::try_ingest_fused_join_block`), improving `join_aggregate` at 100M rows from `223.15 ms` / `24.89 MiB` to `20.67 ms` / `0.06 MiB`.
  - Enabled two-stage leading-column pruning in `RankedParts` without requiring a `MinMax` index, lock-free `AtomicU64` threshold sharing, raw native-slice scanning, and 8-wide branchless `Float64` selection, improving `order_limit` at 100M rows from `38.26 ms` / `4.55 MiB` to `6.91 ms` / `0.08 MiB`.
  - Added maskless numeric `PREWHERE` (`eval_column_prewhere_selection` and `eval_block_prewhere_selection`), sequential sparse progression read-ahead, and a `512 KiB` LRU-bounded compact progression image cap, improving `filter` at 100M rows from `25.47 ms` to `13.24 ms`.
- **Vectorized `Tuple IN`, composite temporal joins, grouped moment stats, and bounded Top-N memory:**
  - Added native typed column probing for constant binary `EvalExpr::Tuple` `IN` lists and allowed column-tuple `InList` predicates in `PREWHERE`.
  - Extended `PackedJoinIndex` to `Date`/`Date32`/`DateTime`, added `DenseJoinGrid` and `FlatPairEntry` for 2-component numeric/temporal composite joins, and added native block kernels for `add_days`/`subtract_days`/`add_weeks`/`subtract_weeks` and `base64_encode`.
  - Implemented `DenseUnaryStats` and `DenseBinaryStats` for `varPop`/`varSamp`/`stddevPop`/`stddevSamp`/`covarPop`/`covarSamp`/`corr`, plus in-place reuse of uniquely-owned `Float64` scratch buffers.
  - Capped per-worker candidate vector reservations in `ranked_scan`, cutting `order_limit` peak tracked query memory nearly in half at 100M rows.

### Fixed

- **Hardened physical partitioning, MPP shuffle, streaming coordinator, and async networking:** Fixed bugs across `PARTITION BY` crash recovery, partition ID injectivity and canonical hashing, transactional partition updates/truncates/FCW lookups, replication LSN ordering, planner partition pruning soundness, `UUID`/`IPv6` shuffle hashing, wire `row_count` DoS protection, shuffle aggregate/distinct/collation correctness, `GatherStream` float ordering and schema validation, `OnNodeError::Skip` error filtering, dedicated internal cluster worker lanes (eliminating 2-node deadlocks and HTTP slow-client starvation), safe stale-socket retry semantics, preserved wrapped protocol `ErrorCode`s, handshake/HELLO timeouts, and test compilation in `coordinator-cluster`.
- **Hardened embedded Raft metastore, replication self-healing, protocol v18, and cluster routing:** Fixed monotonic WAL segment sequencing, sealed-segment corruption checks, contiguous prefix GC, 256 MiB LZ4 snapshot decompression cap, snapshot sequence persistence, `spawn_blocking` disk I/O offloading, client write deduplication (`MetaCommand::Deduplicated`), 2-node bootstrap split-brain prevention, bidirectional Raft membership reconciliation, monotonic failover clocks and leader-delegated manual failover, strict `+1` epoch fencing, `HELLO_FLAG_METASTORE`/`HELLO_FLAG_REPLICATION` authorization enforcement, peer frame-size caps and single-deadline retries, `promote_to_epoch` failback/base-LSN preservation, sibling replica `applied_lsn` preservation, `gen_stop` sender cancellation, `ReplCommit` pre-publish epoch fencing, canonical UUID assignment across UUID-bearing DDLs, transient error retry in `CatalogApplier`, `TRUNCATE`/`OPTIMIZE`/partition `CHANGE TABLE` routing outside Raft DDL history, `local_only` catalog catch-up, pinned `TopologySnapshot` for parallel distributed scans, `local_shard_primary` visibility and placement on replicas, and Shuffle `self_config.id` addressing.
- **Outer `PREWHERE` preservation in views and derived tables:** Combined `existing_prewhere` and `rewritten.prewhere` with `EvalExpr::And` in both `SortingKeyScan` branches of `inline_derived_filter` so outer `WHERE` predicates pushed into views or derived tables are never dropped.

## [0.1.14] - 2026-12-13

### Added

- **Analytical filtering, projections, `PIVOT`/`UNPIVOT`, and `SAMPLE`:**
  - Added SQL syntax and AST support for `QUALIFY`, `LIMIT BY`, `DISTINCT ON`, `* EXCLUDE`/`REPLACE`, `OFFSET ... FETCH ... WITH TIES`, `LIMIT ... WITH TIES`, `PIVOT`/`UNPIVOT`, `SAMPLE k [OFFSET m]`, and `SAMPLE BY` (`coordinator-sql`).
  - Added `SampleKey` validation on `MergeColumns`, `DROP COLUMN` dependency checks (`DEPENDENT_OBJECTS_EXIST`), `SHOW CREATE TABLE` round-trip, and `system.{column_catalog.used_in_sample_key, table_catalog.sample_expression}`.
  - Implemented `BlockDistinctOnCursor`, `BlockLimitByCursor`, `WITH TIES` in `ColumnSort` (with spill parity) and `BlockLimit`, `PIVOT` rewrite to `FILTER` aggregates, `BlockUnpivotCursor`, `SAMPLE` primary-key granule pruning, prepared parameter substitution, and Level-2 distributed routing.
- **Analytical grouping sets, `WITH TOTALS`, and ordered aggregates:**
  - Added `GROUPING SETS`, `ROLLUP`, `CUBE`, `GROUP BY ()`, `WITH ROLLUP`, `WITH CUBE`, `WITH TOTALS`, `grouping(...)`, `agg(x ORDER BY ...)`, `WITHIN GROUP (ORDER BY ...)`, and ordered-set aggregates `percentile_cont`, `percentile_disc`, and `mode`.
  - Registered `ErrorCode::TooManyGroupingSets` (`1118`, `MAX_GROUPING_SETS = 64`), promoted omitted keys to `Nullable`, and implemented single-pass `ingest_multi_set_block`, `OrderedAggBuffer` sorting under `MemoryTracker`/`Reservation`, and `max_group_by_memory` spill parity.
- **Analytical joins, window extensions, bitwise operators, column `COLLATE`, and recursive `UNION DISTINCT`:**
  - Added `ASOF [LEFT] JOIN`, correlated `LATERAL` subqueries and table functions, `[INNER | LEFT] ARRAY JOIN`, `RIGHT SEMI` / `RIGHT ANTI` joins, window `EXCLUDE` and `IGNORE`/`RESPECT NULLS`, negative `lag`/`lead` offsets, SQL bitwise operators (`&`, `|`, `^`, `~`, `<<`, `>>`), column-level ICU `COLLATE 'locale'`, and deduplicated `WITH RECURSIVE ... UNION DISTINCT`.
  - Upgraded `Collation` to an interned 4-byte `Copy` handle backed by ICU `TextCollator` sort keys with `system.column_catalog.collation` and `CHANGE TABLE MODIFY COLUMN` support.
- **Extended SQL UDFs (`TEMPORARY FUNCTION`, SQL UDTF, and SQL UDAF):**
  - Added `CREATE [OR REPLACE] [TEMPORARY] FUNCTION` with `RETURNS TABLE (...)` (UDTF) and `RETURNS R AGGREGATE (INIT = ..., STEP = ..., MERGE = ...[, FINALIZE = ...])` (UDAF), plus `DROP`/`SHOW CREATE`/`EXISTS TEMPORARY FUNCTION`.
  - Implemented session shadowing, transaction/savepoint rollback, inline derived-table UDTF compilation (`system.source_functions`), and parallel/spillable `SqlUserAggregateKernel` (`system.sql_functions` with `is_aggregate_or_window = 1`).
- **Geospatial (GIS) functions, WKT/GeoJSON codecs, and H3 hexagonal indexing:** Added 44 pure-Rust built-in geospatial and H3 SQL functions in `coordinator-functions/src/geo/` backed by `geo`, `wkt`, `geojson`, and `h3o` covering geodesic/planar metrics, DE-9IM topological predicates, constructive operations, WKT/GeoJSON codecs, and H3 indexing with bounded output guardrails (`TOO_LARGE_ARRAY_SIZE`).
- **Materialized Views and Temporary Views:** Added `CREATE [OR REPLACE] [TEMPORARY] VIEW`, `CREATE [OR REPLACE] MATERIALIZED VIEW` (`TO target`, owned `.inner_id.<uuid>`, `POPULATE`, `WITH [NO] DATA`, `REFRESH EVERY | AFTER ... [OFFSET ...] [APPEND | REPLACE]`), `REFRESH MATERIALIZED VIEW [CONCURRENTLY]`, `DROP`/`SHOW CREATE`/`EXISTS MATERIALIZED VIEW`, `SYSTEM PAUSE / RESUME REFRESH`, `ErrorCode::MaterializedViewCycle` (`1120`), cascading incremental delta execution (`MAX_MV_DEPTH = 16`), atomic staging-table concurrent refresh, `MaterializedViewScheduler`, and `system.materialized_view_refreshes`.
- **Modern DML (`RETURNING`, `UPDATE ... FROM`, `DELETE ... USING`, `ON CONFLICT`, `REPLACE INTO`, `MERGE INTO`):** Added row-addressed `RowLocator`/`RowUpdate` mutations on both `Memory` and `MergeColumns`, `INSERT ... DEFAULT VALUES`, `ON CONFLICT` / `REPLACE INTO`, `UPDATE ... FROM`, `DELETE ... USING`, `MERGE INTO`, `RETURNING`, `CHECK` enforcement, `ErrorCode::ConflictTargetRequired` (`1119`), and `allow_unfiltered_mutations` (default `0`).
- **Prepared statements and typed bind parameters:** Added `PREPARE`, `EXECUTE`, `DEALLOCATE [PREPARE]`, typed bind parameters (`?`, `$1`, `:name`, `@name`, `{name:Type}`), catalog-versioned session plan caching, Rust `Connection` parameter APIs, native wire protocol v16 (`REQUEST_QUERY_PARAMS`, `REQUEST_PREPARE`, `REQUEST_EXECUTE`, `REQUEST_DEALLOCATE`), HTTP `param_<name>=<val>` binding, cluster AST substitution, and error codes `1112`–`1115`.
- **Sequences, identity columns, and auto-increment:** Added persistent and `TEMPORARY` sequences (`CREATE`/`CHANGE`/`DROP`/`SHOW CREATE`/`EXISTS SEQUENCE`), `nextval`/`currval`/`lastval`/`setval`, `AUTO_INCREMENT`, `GENERATED {ALWAYS | BY DEFAULT} AS IDENTITY`, `SMALLSERIAL`/`SERIAL`/`BIGSERIAL`, `OVERRIDING {SYSTEM | USER} VALUE`, CRC32C `SequenceStateStore`, `ReplicationEntry::SequenceAdvance` (`TAG = 6`), `system.sequences`, and error codes `GENERATED_ALWAYS_COLUMN` (`1116`) and `SEQUENCE_EXHAUSTED` (`1117`).
- **SQL Triggers:** Added `CREATE [OR REPLACE] TRIGGER` (`BEFORE`/`AFTER`, `INSERT`/`UPDATE [OF cols]`/`DELETE`, `FOR EACH {ROW | STATEMENT}`, `WHEN`, `OLD`/`NEW`, `SET NEW.<col>`, `RETURN NULL`, `RAISE EXCEPTION`, nested DML), `DROP TRIGGER`, `CHANGE TABLE ... ENABLE | DISABLE TRIGGER`, `SHOW CREATE`/`EXISTS TRIGGER`, `MAX_TRIGGER_DEPTH = 16` (`ErrorCode::TriggerRecursionLimit`, `1121`), `system.triggers`, and primary-only replication semantics.
- **Stored Procedures and anonymous `DO` blocks:** Added `CREATE [OR REPLACE] PROCEDURE`, `DROP`/`SHOW CREATE`/`EXISTS PROCEDURE`, `CALL`, anonymous `DO` blocks, lexical variables, `SELECT ... INTO [STRICT]`, control flow (`IF`/`WHILE`/`LOOP`/`FOR`/`EXIT`/`CONTINUE`/`RETURN`/`RAISE EXCEPTION`), `BEGIN ... EXCEPTION WHEN ...` over MVCC savepoints (`SQLSTATE`, `SQLERRM`, `SQLCODE`), `MAX_CALL_DEPTH = 32` (`1122`, `1123`), RBAC `Privilege::Execute`, `system.procedures`, and replication bootstrap support.
- **Time-series gap filling (`WITH FILL`, `INTERPOLATE`, `LOCF`), time windows, and event analytics:** Added `ORDER BY ... WITH FILL [FROM] [TO] [STEP] [STALENESS] [INTERPOLATE (...)]` with `LOCF`, scalar windowing functions (`time_bucket`, `tumble_start`, `tumble_end`, `hop_start`, `hop_end`), and event-sequence/funnel aggregates (`retention`, `window_funnel`, `sequence_match`, `sequence_count`, `sequence_next_node`).

### Fixed

- **Storage, transactions, and catalog hardening:** Preserved pre-truncate/pre-drop staged parts and merge pins across active `SAVEPOINT`s in `MergeColumns`; cleared non-dirty engine tx state in `StorageSession::end_tx` and aborted staged directories in `PreparedMergeColumnsTx::abort`; enforced fail-closed `TRANSACTION_CONFLICT` checks on concurrent autocommit `UPDATE`/`DELETE`/`MERGE` and pending mutations; fixed missing baseline errors on `CREATE TEMPORARY TABLE` inside transactions/procedures; registered `ErrorCode::NoDataFound` (`1124`) and `ErrorCode::TooManyRows` (`1125`); tracked dependent FK tables and dictionaries in `stage_rename_table_with_validation`; cleaned up staged sequence UUIDs and temporary sequences/triggers on failure or rollback.
- **Engine, procedures, MV refresh, and replication hardening:** Blocked prepared `BEGIN`/`COMMIT`/`ROLLBACK` inside stored procedures; rejected unformattable embedded SQL in `CREATE PROCEDURE`; invalidated `CachedPlan` reuse under restricted `SelectAccess`; clamped `REFRESH EVERY`/`AFTER` intervals to prevent `i64` wraparound; cleaned up staging tables, internal savepoints, and handles during MV refresh; staged `DROP INDEX` replication inside transactions; dropped stale procedures in `default` on replication re-bootstrap.
- **Execution operator hardening:** Maintained live key tracking for `pending_updates` in `ConflictMode::UniqueProbe`; deduplicated and sorted multi-event `FOR EACH STATEMENT` triggers in `MERGE` and `ON CONFLICT`; restored re-entrant `InsertedBatch` bindings during nested incremental MV execution; fixed multi-column `WITH FILL FROM` partition interpolation resets; passed outer rows into `LATERAL ... ON` and `ASOF JOIN` key evaluation; added deadline checks and `MemoryTracker` reservations to `ASOF JOIN`, `IGNORE NULLS` window navigation, `LATERAL` materialization, and ordered `DISTINCT` aggregate finalization.
- **Planner and function hardening:** Validated scalar arity before `UInt64` sequence binding; shifted row-dependent `DEFAULT` column indices inside row triggers; handled `DEFAULT` on `Nullable` row-dependent columns in `MERGE INSERT` and `VALUES`; preserved `ALIAS` columns for `ON CONFLICT DO UPDATE` triggers and pre-populated `SET NEW` columns for self-recursive triggers; fixed `LowCardinality(Nullable(T))` UDAF binding and aggregate `ORDER BY` collations; fixed `merge_local` sort tracking and 256-bit/`UInt128` timestamps in event aggregates; stabilized `percentile_cont` interpolation; fixed `time_bucket` integer bucketing and overflow-checked temporal alignment.
- **Cluster routing, native protocol, and workspace lints:** Capped native TCP v16 query parameter counts at `65_535`; boxed `ClientStream`/`ServerStream` TLS variants; routed persistent UDAFs and sequence functions through Level-2 distributed execution; preserved `WITH` CTE clauses in distributed `INSERT ... SELECT`; guarded multi-shard routing against unsupported `IDENTITY`/`SERIAL`, `CALL`/`DO`, materialized views, and streaming `REPLACE`/`ON CONFLICT`/`RETURNING`; resolved all 262 workspace `clippy::all` warnings.

## [0.1.13] - 2026-12-11

### Added

- **Full distributed SQL execution across cluster shards:**
  - Extended Level-1 fast paths with two-stage `HAVING` pushdown over algebraic aggregates (`count`, `sum`, `min`, `max`, `avg`) and fast-path `UNION ALL`, and fixed snake_case/combinator aggregate name detection in `MergePlan`.
  - Added Level-2 universal distributed engine (`DistributedTableProvider` and `DistributedTable` pushdown for columns, primary-key `key_ranges`, and `prewhere`) enabling distributed `JOIN`, `WITH`/`WITH RECURSIVE`, subqueries, window functions, `UNION`/`INTERSECT`/`EXCEPT`, `VIEW` expansion, mixed `TEMPORARY`/`system.*` joins, and CTAS.
  - Added native protocol v15 multi-frame streaming (`REQUEST_QUERY_STREAM`, `STATUS_STREAM_HEADER`/`BATCH`/`END`) with automatic replica fallback and HTTP streaming.
- **Multi-statement ACID transactions with MVCC Snapshot Isolation:**
  - Added `BEGIN`/`START TRANSACTION [READ WRITE | READ ONLY]`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`, `ROLLBACK TO [SAVEPOINT]`, `RELEASE [SAVEPOINT]`, and `SET TRANSACTION`.
  - Implemented non-blocking MVCC Snapshot Isolation, immediate read-your-own-writes across `MergeColumns` and `Memory`, First-Committer-Wins conflict checks (`TRANSACTION_CONFLICT`, `1110`; `UNKNOWN_SAVEPOINT`, `1111`), disjoint rebase, and FK write-skew detection.
  - Added copy-on-write transactional DDL (`CatalogTxOverlay`) with CRC32C-verified `tx_commit.log` in `system-head.cdb`, `system.transactions`, single-request HTTP transaction support, and automatic rollback on disconnect.

### Fixed

- **`FixedString` to `Variant` casting:** Preserved raw NUL padding when parsing `FixedString` text into `Variant`, matching all 25,548 golden conversion cases.
- **Storage engine seam isolation:** Moved replication and bootstrap hooks behind `StorageEngine` (`ReplicationBootstrapMode` and `EngineRegistry::engine_with_bootstrap_mode`) so `coordinator-engine` and `coordinator-cli` never reference concrete storage crates outside `coordinator-engine/src/registry.rs`.
- **Join cost short-circuiting and planner/executor tests:** Short-circuited `should_swap_join` when the left child has no cost estimate and updated schemaless outer/anti join and conditional `sum` planner tests.

## [0.1.12] - 2026-12-10

### Added

- **Native `Float16` data type:** Added IEEE 754 binary16 `Float16` across the type system, columnar storage (`MergeColumns` and `Memory`), SQL expressions and aggregates, `to_float16*` conversion functions, `QBit(Float16, D)`, `vector_similarity` HNSW indexes over `Array(Float16)`, and Apache Arrow IPC, Parquet, NumPy (`<f2`/`>f2`), Protobuf, MessagePack, CSV, TSV, JSON Lines, and binary codecs.

## [0.1.11] - 2026-12-10

### Added

- **Per-shard primary-owned hybrid-log data replication:** Added per-shard primary-to-replica replication for `MergeColumns` (immutable part streaming with Merge Coalescing) and `Memory` (atomic delta frames and constraint-group commits), canonical UUID-preserving DDL replication, `async` and `semi_sync` (`RPO=0`) modes, Online Snapshot Bootstrap with bandwidth throttling, lag-aware `read_preference`, `SYSTEM PROMOTE REPLICA` with epoch fencing, `SYSTEM SYNC REPLICA` / `PAUSE` / `RESUME REPLICATION`, `system.replication_status`, extended `system.nodes` metrics, wire protocol v14, XML configuration, E2E multi-node tests, and documentation.

## [0.1.10] - 2026-12-10

### Added

- **Global SQL user-defined scalar functions:** Added `CREATE [OR REPLACE] FUNCTION [IF NOT EXISTS] name AS (params) -> expr`, `DROP FUNCTION [IF EXISTS] name`, `SHOW CREATE FUNCTION`, `EXISTS FUNCTION`, durable `user_defined/*.sql` catalog persistence, `system.sql_functions` integration, scoped vectorized binding, and cluster DDL broadcast.

## [0.1.9] - 2026-12-10

### Fixed

- **Aggregates and window classification:** Detected aggregates nested inside window `OVER`/`FILTER` and query `ORDER BY` clauses when classifying whole-table aggregate queries; tracked accumulator heap memory across all block aggregate paths (`AggState::track_heap`, parallel ungrouped aggregation, and partial group merges); fixed `BlockKey::Value(Value::Null)` handling in `DistinctSet::insert_key`; returned inner empty values for non-nullable `-Null` aggregates; skipped NULLs in `uniqExact` dense accumulators and checked `holds_null()` in `argMin`/`argMax` `Float64` fast paths; returned signed `Int64` for `Date32` quantiles and fixed `quantileDeterministic` state layout.
- **Expression evaluation, functions, and types:** Checked `literal_type` in `compare_const` cross-type fast paths and guarded `dense_f64`/`case_block` on `view.nulls.is_none()`; fixed `array_fold` NULL accumulator, `array_product` `Decimal` overflow, NULL needles in `array_contains`/`index_of`/`count_equal`/`remove`, `bit_shift_left`/signed right-shifts, `to_string(Bool)` block evaluation, temporal/TZif/POSIX `TZ` edge cases (`format_datetime`, `start_of_interval`, `date_diff`/`age`, `DateTime -> Date`/`Date32`/`DateTime64` clamping), `Int256::MIN` vs `Float64` boundary, signed integer hashing in `cityhash64`/`uniqCombined`, `regex_extract` empty pattern, `format`/`printf`/`pad`/`repeat`/`position_utf8`, `random_printable_ascii`/`random_fixed_string`, and non-`String` map keys / `BFloat16` / `QBit` in `extract_json`.
- **Planner, joins, CTEs, and index pruning:** Required upfront schemas on both children for `Left`/`Right`/`Full`/`Anti` `BlockHashJoin` and fixed serial unmatched-right EOF draining; fixed correlated `VALUES` subqueries and post-window `PlanNode::Expand` register relocation; fixed `BlockRecursiveCteScan::refill` cleanup on error; fixed `sum(CASE ...)` rewrite under nullable branches, `bind_coalesce` always-NULL arguments, non-capturing lambda rebasing, and `Step::Filter(InSubquery)` collection; disabled vector/QBit/full-text candidate rewriting inside correlated subqueries and under `NULLS FIRST`/`LIMIT 0`; fixed QBit transposed candidate pruning; prevented MinMax false-negative pruning on `!= NaN` and fixed `FixedString` / `Enum`-vs-`String` sorting-key pruning; fixed `merge(...)` widened composite casting and `inline_derived_filter` metadata preservation.
- **Storage, merges, and recovery:** Fixed `MergeColumns` aggressive `OPTIMIZE TABLE` merge selection (`Selector::allow` and `Selector::max_parts`), part mutation patches/type mismatches/TTL-expired columns, atomic staged `INSERT` intent writes (`tmp_insert_stage_*` + `rename_new`), ranked top-K late materialization (`RankedParts::cursor` and computed `DEFAULT` leading sort columns), physical row addressing when realizing `full_text` and `vector_similarity` indexes on parts with lightweight deletes, and waking mutation waiters if `sync_dir` fails after deferred publication. Fixed durable `Memory` snapshots (`Persistence::last_commit`), interleaved `memory.bin` / `memory_groups.bin` recovery, batched multi-row `ON UPDATE CASCADE`, and container retirement races in `maybe_retire_empty_database`. Rejected `ALIAS` reads and non-primary `ORDER BY` targets in `TTL` rules, and fixed `FOREIGN KEY` parent resolution and structural AST `RENAME COLUMN`.
- **Memory accounting, formats, cluster, and Playground:** Added exact-byte fallback in `MemoryTracker::reserve_ahead` when speculative batch-ahead fails; released reservations in `LimitCursor`/`BlockLimit` and `NativeArrowDecoder`; spilled/re-partitioned on external aggregation budget exhaustion; fixed Arrow/Parquet projections, IPC `EofReader`, `UUID` endianness, CRLF CSV framing, SQL `VALUES` comments, streaming `binary_rows` compaction, `LowCardinality(Nullable(T))` NULL decoding, `generateRandom` with `Nested`, and `values(...)` single-column `Tuple`. Fixed distributed `GROUP BY` ordinals, `UInt256`/`Int256`/`Decimal` aggregate merging, and CTE local-only classification; fixed `file()` glob Playground isolation, Playground session/upload ownership & locking, `spawn_blocking` offload for Playground lifecycle, per-WebSocket `TextDecoder`, HTTP local `INSERT` byte accounting, UTF-8 truncation in node status frames, and restoring in-flight client history rows on flush failure.

### Security

- **RBAC enforcement for distributed writes and DML:** Authorized `INSERT` (SQL and streaming `FORMAT`), `UPDATE`, `DELETE`, and `CHANGE TABLE` against the session's access policy on the coordinator before forwarding traffic to remote shards, closing an RBAC bypass on inter-node sessions.
- **Eliminated unchecked unsafe pointer read:** Replaced unchecked `unsafe` `buffer::bytes_of` in `coordinator-columns` (reachable from `ColumnView::as_bytes`) with `bytemuck::bytes_of` bounded by `bytemuck::NoUninit`.
- **Regex stack overflow protection:** Bounded recursive regex group nesting depth in `coordinator_types::Regex` at 256 levels so deeply nested SQL regex patterns return a clean compilation error instead of overflowing the server thread stack.

## [0.1.8] - 2026-12-10

### Added

- **Scalable multi-node cluster architecture:** Added `coordinator-cluster` and object-based `<nodes>` configuration in `config.xml` with no master node, supporting shards, per-shard `<replicas>`, per-server `<self><secret>` constant-time SHA-256 verification on `HELLO_FLAG_LOCAL_ONLY` sessions, `<on_node_error>` (`skip` | `fail`), pluggable `INSERT` placement policies (`most_free` | `fill_local_first`) below `<max_disk_usage_percent>`, automatic `SELECT` read fallback to live replicas, parallel DDL/`UPDATE`/`DELETE` broadcast, lazy schema catch-up, streaming formatted `INSERT` over native TCP and HTTP, versioned `REQUEST_NODE_STATUS`, and `system.nodes`.

### Changed

- **Per-database `<db>-head.cdb` and `<db>-data-N.cdb` storage layout:** Separated each SQL database's metadata, superblocks, checkpoint, and WAL into `<db>-head.cdb` and its table data into rolling `<db>-data-N.cdb` segments (default 1 GiB each), anchored global catalog state on `system-head.cdb`, added automatic file cleanup when a dropped database empties, and updated backup/restore and recovery routing.
- **Structured `config.xml` and fail-closed `users.xml`:** Reorganized `config.xml` into clear top-level sections under `<coordinator>` (`<storage>`, `<native>`, `<http>`, `<security>`, `<limits>`, `<cache>`, `<background>`, `<metrics>`, `<client_history>`, `<cluster>`, `<logger>`), fixed `<storage><policies>` object parsing, and redesigned `users.xml` into object-based `<role><name>` and `<user><name>` entries with `<password_sha256>`, explicit `<admin>true</admin>`, fail-closed default access, `database.*` wildcards, and boolean `<system>`.

## [0.1.7] - 2026-12-09

### Added

- **`coordinator-db init` command and missing-config startup hint:** Added `coordinator-db init [--path DIRECTORY] [--force]` to generate starter `config.xml` and `users.xml.example` files without overwriting existing files unless `--force` is passed, and added a startup log hint when `coordinator-db serve` runs on built-in defaults without a `config.xml`.

### Fixed

- **`file()` glob handling:** Fixed `file()` glob resolution when `user_files` has not been created yet.

## [0.1.6] - 2026-12-08

### Added

- **Interactive documentation components:** Added glossary tooltips, structured parameter fields, and collapsible accordion sections across documentation pages.

### Changed

- **Workspace formatting:** Formatted Rust source files across the workspace with `rustfmt`.

## [0.1.5] - 2026-12-08

### Added

- **Repository ignore rules:** Added AI agent instructions, tool directories/traces, `/knowledge/`, and `/plans/` to `.gitignore`, untracked those files from Git, and updated error code registry references to `docs/operations/error-codes.mdx`.
- **Automatic changelog commit hook:** Added a `prepare-release` Lefthook `pre-commit` hook to automatically update `CHANGELOG.md` and workspace version on commit (later removed in `0.1.20`).

### Changed

- **Linux release binary glibc 2.28 compatibility:** Updated the GitHub Actions release workflow to build Linux `x86_64` and `aarch64` release binaries inside `manylinux_2_28` containers and verify no `GLIBC` symbol newer than `2.28` is linked, fixing `GLIBC_2.39 not found` errors on older Linux distributions.
- **Versionless release archive names and atomic API cleanup:** Removed version tags from GitHub release archive filenames so `/releases/latest/download/coordinator-db-<target>.tar.gz` URLs stay stable across releases, and replaced deprecated `Atomic::fetch_update` calls with `try_update` in `coordinator-storage-mergecolumns` and `coordinator-exec`.

### Fixed

- **Documentation intro:** Fixed introductory documentation copy.

[Unreleased]: https://github.com/coordinatordb/coordinatordb/compare/0.1.20...HEAD
[0.1.20]: https://github.com/coordinatordb/coordinatordb/compare/0.1.19...0.1.20
[0.1.19]: https://github.com/coordinatordb/coordinatordb/compare/0.1.18...0.1.19
[0.1.18]: https://github.com/coordinatordb/coordinatordb/compare/0.1.17...0.1.18
[0.1.17]: https://github.com/coordinatordb/coordinatordb/compare/0.1.16...0.1.17
[0.1.16]: https://github.com/coordinatordb/coordinatordb/compare/0.1.8...0.1.16
[0.1.8]: https://github.com/coordinatordb/coordinatordb/compare/0.1.6...0.1.8
[0.1.6]: https://github.com/coordinatordb/coordinatordb/compare/0.1.5...0.1.6
[0.1.5]: https://github.com/coordinatordb/coordinatordb/compare/0.1.4...0.1.5
