# 0.1.45 (December 30th, 2026)

### Fixed

- backup: remap projection IDs, skipping indexes, and mark headers accurately during backup/restore and qualify unqualified FK, materialized view, and dictionary references
- backup: harden local backup path and symlink checks, fix inline `base_backup` RBAC checks, and clean up failed CLI restores safely
- cli: clean up daemon process groups, preserve active transactions during tab completion, and recover cleanly after oversized inserts and imports
- cluster: fix Raft partial WAL rollback, node address updates, canonical catalog keying, `DROP DATABASE` global-function isolation, and shard failover liveness checks
- cluster: fix distributed transaction dirty tracking, HTTP DTX session isolation, remote DAG error aborts, join-key subquery rewriting, `NaN`/distinct merges, pushdown literals, and two-phase search over generated columns
- cluster: harden replication bootstrap fencing, LSN/ACK epoch resets on promotion, `WAIT ALL` acknowledgments, stale-segment purging, and `MemoryStore` group-table filtering
- formats: fix `ZIP`, `MessagePack`, `NPY`, `Protobuf`, `CSV`/`Values`, `XLSX`, glob-brace, Arrow schema/memory, block-chain OOM, and chart tick overflow edge cases
- functions: fix `abs(Decimal32::MIN)`, `greatest`/`least`, array membership/intersect casts, `hash`/`uniq`/`topK`/`mapSubtract`/`arrayFirstOrNull`, `date_diff`/`age`, `st_geom_from_wkt`/`st_geom_from_geojson`, `json_set`, `regr_*`/`covar`/`corr` `NaN` behavior, `sum`/`sumMap` `Decimal`, `uniqExact`, and `file()`/`archive` inference
- search: harden `VectorStore` quantizer validation, zero-norm exact search, payload filter semantics, index fallback cleanup, schema revision tracking, and multi-part BM25 stats
- security: enforce Row-Level Security as a security barrier across `SELECT`/`UPDATE`/`DELETE`/`ON CONFLICT`/`REPLACE`, block subquery and DDL/backup/MV/trigger RLS bypasses, and harden Argon2 DoS and anti-lockout guards
- security: enforce active-account, `EXECUTE`, and `SETTINGS PROFILE` checks across streaming, DAG, and prepared statements, redact secrets in truncated SQL previews, and enforce immediate Playground session revocation and `url()` SSRF checks
- server: prevent `EXCEPTION WHEN OTHERS` from swallowing resource-limit errors, fix timeout `Instant` overflows, restore pre-transaction session settings cleanly, and enforce `max_read_rows`/`max_result_rows` across distributed and streaming paths
- sql: fix CBO semi/anti join stats, right-semi and dictionary-`NaN` runtime filters, `EXPLAIN` discarded-subquery pruning, `USING`/`NATURAL` scopes, trigger database scoping, and join/ordered-aggregate column pruning
- sql: fix window constant offsets, `RANGE` bounds, projected window panics, top-N float ordering, `WITH FILL` non-finite float loops, parallel `DISTINCT`/external-aggregation collations, `MemoryTracker` overflow accounting, and parser/formatter/catalog edge cases
- storage: fix `ColumnStore` transactional `ALTER TABLE`/mutations, extrema with uncommitted deletes, `NaN`/float/composite bounds, codecs, column-only TTL detection, and corrupt in-doubt transaction intent recovery
- storage: fix `MemoryStore` snapshot visibility, `MODIFY SETTING` cap trimming, diamond FK cascades, derived-column mutations, container superblock/WAL recovery, and object-store multipart upload and cache invalidation
- types: fix `DataType` printing, `Float32`-to-`Decimal` overflow, `IPv6` parsing, `JSON` typed paths and subcolumns, `Variant` overflow fallbacks, regex matching, `TZif`/pre-epoch `DateTime64` calendar math, and `QBit` prefix consistency

# 0.1.44 (December 28th, 2026)

### Added

- cluster: push `FINAL` reads down to remote shards in distributed queries
- sql: add `SELECT ... FINAL` table modifier in `FROM` and `JOIN`
- sql: add `read_merged_final` query setting to apply `FINAL` folding automatically to `replace` and `sum` tables
- storage: add `replace` and `sum` merge modes for `ColumnStore` tables via `merge_mode`, `merge_version_column`, `merge_delete_column`, and `merge_sum_columns`
- storage: preserve soft-delete tombstones across partial merges and drop them on `FINAL` reads and full-partition merges

# 0.1.43 (December 27th, 2026)

### Added

- cluster: propagate end-user identity and active roles across inter-shard query, insert, DAG, transaction, and search RPCs
- http: return `403` for row policy or setting constraint violations and `429` for quota or concurrent-query limits
- protocol: bump native wire protocol to v23 with shard query and insert identity framing
- security: add row-level security policies (`CREATE`/`ALTER`/`DROP`/`SHOW ROW POLICY`, `SHOW CREATE ROW POLICY`) enforced across `SELECT`, `INSERT`, `UPDATE`, `DELETE`, and `MERGE`
- security: add settings profiles (`CREATE`/`ALTER`/`DROP`/`SHOW SETTINGS PROFILE`, `SHOW CREATE SETTINGS PROFILE`) with inheritance and `MIN`/`MAX`/`READONLY`/`WRITABLE` constraints
- security: add time-windowed resource quotas (`CREATE`/`ALTER`/`DROP`/`SHOW QUOTA`, `SHOW QUOTAS`, `SHOW CREATE QUOTA`) tracking queries, errors, rows, and execution time
- server: add `max_read_rows`, `max_result_rows`, and `max_concurrent_queries` resource-governance settings
- system: add `system.row_policies`, `system.settings_profiles`, `system.quotas`, and `system.quota_usage` tables

# 0.1.42 (December 27th, 2026)

Built-in table engines have been renamed to match `VectorStore` with no legacy aliases: `MergeColumns` is now `ColumnStore` and `Memory` is now `MemoryStore`.

### Changed

- storage: rename `MergeColumns` engine to `ColumnStore`
- storage: rename `Memory` engine to `MemoryStore`

# 0.1.41 (December 27th, 2026)

### Added

- cli: add `-h`/`--host` and `-p`/`--port` flags to `serve`, `start`, `client`, batch query mode, and `ping`
- cluster: add distributed hybrid search across shards for vector Top-K, BM25 full-text Top-K, scalar weighted scoring, and global Reciprocal Rank Fusion (`rrf_score`)
- cluster: add `bm25_global_idf` setting for cluster-wide BM25 IDF and average document length aggregation
- cluster: add two-phase late payload materialization (`distributed_search_two_phase`) and `distributed_search_oversample` setting for distributed search
- functions: add `regex_replace` (alias `regexp_replace`) and `split_part` string functions
- functions: add `date_trunc`, `date_part` (alias `extract`), `parse_datetime` (alias `strptime`), and `parse_datetime_or_null` date/time functions
- functions: add `bool_and` (alias `every`), `bool_or`, `json_agg`, and `json_object_agg` aggregate functions
- functions: add `json_build_object` (alias `json_object`), `json_build_array` (alias `json_array`), `json_set`, and `json_remove` JSON functions
- functions: add `unnest`, `json_each`, and `json_array_elements` table functions
- protocol: bump native wire protocol to v22 with `Float64` settings encoding and inter-shard search RPCs
- sql: add `EXTRACT(field FROM expr)` syntax and `AS alias(c1, c2, ...)` column aliases on table functions
- sql: report distributed search plans and stage timings in `EXPLAIN` and `EXPLAIN ANALYZE`

### Changed

- cli: move the short help flag from `-h` to `-?` (`--help` is unchanged)

### Fixed

- cluster: preserve shard-local Top-K pushdown for non-root vector, full-text, and QBit subplans inside multi-stage DAG queries
- search: aggregate local BM25 corpus statistics across all active `VectorStore` segments for consistent multi-segment scores

# 0.1.40 (December 27th, 2026)

Static `users.xml` authentication has been removed in favor of live SQL RBAC and environment-variable first-boot admin bootstrap.

### Added

- security: add `COORDINATORDB_ADMIN_USER`, `COORDINATORDB_ADMIN_PASSWORD`, and `COORDINATORDB_ADMIN_PASSWORD_FILE` for first-boot admin creation

### Removed

- security: remove `users.xml`, `<security><users_file>` config, `users.xml.example` template generation, and the `source` column from RBAC system tables

# 0.1.39 (December 27th, 2026)

### Added

- cluster: replicate pre-hashed `Argon2id` RBAC changes via the Raft metastore with automatic cross-node login catch-up
- functions: add `current_roles()` scalar function
- security: add live SQL RBAC (`CREATE`/`ALTER`/`DROP`/`SHOW USER` and `ROLE`, `GRANT`, `REVOKE`, `SET ROLE`, `SHOW GRANTS`, `SHOW CREATE USER`/`ROLE`) with `Argon2id` password hashing
- security: redact passwords and password hashes in query logs, running queries, client history, audit logs, and error logs
- system: add `system.users`, `system.roles`, `system.role_grants`, and `system.grants` tables

### Changed

- security: rename the `CHANGE` RBAC privilege to `ALTER`

### Fixed

- system: stop recording spurious `SYNTAX_ERROR` entries in `system.errors` during lossy SQL tokenization

# 0.1.38 (December 26th, 2026)

`CHANGE TABLE` and `CHANGE SEQUENCE` have been replaced with standard SQL `ALTER TABLE` and `ALTER SEQUENCE` with no legacy aliases.

### Changed

- sql: replace `CHANGE TABLE` and `CHANGE SEQUENCE` with `ALTER TABLE` and `ALTER SEQUENCE`, freeing `change` as an unquoted identifier
- sql: speed up top-N window and ranked scans with batched sparse progression reads, encoded Stage-0 `PREWHERE` pushdown, and early cutoff pruning
- system: report `"Alter"` instead of `"Change"` for `query_kind` in `system.query_log`, `system.processes`, and metrics

### Fixed

- formats: allow `protobuf_schema_directory` paths resolved through OS-level symlink ancestors while keeping `user_files` confinement

# 0.1.37 (December 26th, 2026)

### Changed

- build: align Node.js (`24`) and Rust (`1.98.1`) across Docker, toolchain, CI, and release workflows, pin GitHub Actions to commit SHAs, and add Linux ARM64 CI and Dependabot
- build: build fresh Playground assets in the release workflow and enforce `--locked` Cargo builds

### Fixed

- cluster: fix 2-node Raft split-brain bootstrap, stale snapshot overwrites, distributed transaction `INSERT ... SELECT` deadlocks, and metastore DDL reconciliation
- cluster: defer online replication bootstrap publication until SHA-256 verification and avoid repeated bootstrap loops on existing tables
- formats: block chained block-decompression expansion bombs, harden Protobuf import and streaming limits, and fix Arrow `Decimal`/`Time32`/dictionary-null validation
- playground: cap terminal WebSocket frame sizes, move file operations off async worker threads, sanitize upload filenames, and add per-session OSC-8 tokens
- security: add connect-time DNS IP validation and disable redirects for `url()` and inline `S3`/`R2` connectors
- server: bound concurrent Prometheus scrapes and TCP connections and fix daemon PID, `/dev/stdout`, and host-only TLS URI handling
- sql: fix panic on `ORDER BY ... LIMIT 0` in ranked top-N scans, bound postfix expression depth, redact secrets in dollar-quoted strings, and fix `EXPLAIN` ending with `--` comments
- storage: fix `Memory` MVCC snapshot ordering, `VectorStore` rename/compaction races, catalog FK drop order on restore, and object-store fsync and backup copy durability

# 0.1.36 (December 25th, 2026)

### Fixed

- backup: enforce destination allowlists, archive path/size guards, and atomic manifest updates across single-node and cluster backup/restore
- cluster: keep in-memory replica state unchanged until durable metadata writes succeed and harden Raft failover, DAG execution, and 2PC recovery
- formats: add bounds and overflow checks for binary blocks, native wire decoding, Arrow IPC, archives, Protobuf, and XLSX inputs
- security: block path traversal in replicated parts and backups, cap replication frame and bootstrap allocations, and harden audit log secret redaction
- sql: fix nested lambda scoping, CTE indexing in `EXPLAIN`, TTL `ORDER BY` virtual-column checks, decimal extreme-exponent zero parsing, and `UNION ALL` runtime filter leakage
- sql: fix `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` without `ORDER BY`, `NaN`/`Inf` poisoning in sliding `Float64` windows, `NaN` `min`/`max` results, `NULLS FIRST`/`LAST` ordering, negative `lag`/`lead` offsets, and parallel memory/deadline tracking
- storage: fix container validation, WAL recovery, atomic catalog writes, lock release, and concurrent part visibility

# 0.1.35 (December 25th, 2026)

### Added

- backup: add online SQL `BACKUP`, `RESTORE`, and `KILL BACKUP` supporting `File`, `Disk`, `S3`, and `R2` destinations across `MergeColumns`, `Memory`, and `VectorStore`
- backup: support full catalog object restore, incremental `base_backup` chains, bandwidth throttling, async jobs, CRC32C verification, and inline credential redaction
- cluster: add distributed cluster backup and restore over native protocol v21 with parallel direct-to-destination shard writes and cross-topology restore
- security: add `<backups>` allowlists in `config.xml` and `<backup>`/`<restore>` RBAC privileges
- system: add `system.backups` table

# 0.1.34 (December 24th, 2026)

The executable has been renamed from `coordinator-db` to `coordinatordb`.

### Changed

- build: update container image `ENTRYPOINT`/`HEALTHCHECK` and release archive names to `coordinatordb`
- cli: rename the binary to `coordinatordb` and runtime PID files to `coordinatordb.pid` and `coordinatordb.supervisor.pid`

# 0.1.33 (December 24th, 2026)

### Added

- metrics: add dedicated Prometheus `/metrics` HTTP exporter (`<metrics><prometheus>` in `config.xml`) with optional Basic Auth and 13 `coordinatordb_*` metric families
- metrics: add lock-free engine, cache, spill, and query telemetry with zero overhead when disabled

# 0.1.32 (December 24th, 2026)

### Added

- storage: add safe-Rust dense column codecs (`DICT`, `FSST`, `RLE`, FastLanes `BITPACK`, `ALP`/`ALP-RD`, and per-stream `ZSTD_DICT`)
- storage: enable zero-config automatic packing and encoded `PREWHERE` pushdown on `MergeColumns` streams
- storage: support three-stage composable `CODEC(...)` pipelines and `TTL ... RECOMPRESS CODEC(ZSTD_DICT)`

# 0.1.31 (December 24th, 2026)

### Added

- cluster: add distributed `EXPLAIN ANALYZE` and `EXPLAIN (FORMAT JSON)` with per-stage timings, per-shard breakdowns, and skew warnings
- playground: add Visual Plan Explorer modal with interactive operator tree, timing bars, misestimate badges, and shard skew tables
- sql: add `EXPLAIN ANALYZE` execution profiling and `EXPLAIN (FORMAT TREE | TEXT | JSON, IO | BUFFERS)` across `SELECT`, `INSERT`, `UPDATE`, `DELETE`, and `MERGE`
- storage: expose per-scan pruning, cache hit ratio, search, and remote S3/R2 I/O counters in `EXPLAIN ANALYZE`

# 0.1.30 (December 23rd, 2026)

### Added

- server: add `<query_log>` configuration in `config.xml` and `SYSTEM FLUSH LOGS` support for `system.query_log`
- system: add persistent `system.query_log` table with 29 columns tracking completed, failed, cancelled, and timed-out queries

### Changed

- system: increase default `system.client_history` retention (`<client_history><ttl_days>`) from `30` to `180` days

# 0.1.29 (December 23rd, 2026)

### Added

- formats: add `chart` output format (`FORMAT chart`) supporting 15 chart types with Unicode terminal text and standalone light/dark SVG renderers
- sql: add 14 chart query settings (`chart_kind`, `chart_render`, `max_chart_rows`, and axis/sizing overrides)

# 0.1.28 (December 23rd, 2026)

### Changed

- sql: route bounded `ROW_NUMBER()` and `ROWS`-frame top-N window queries through late-materialized ranked scans with linear `Float64` running-sum/average passes
- storage: enable leading-key stage-0 threshold pruning and cross-lane cutoff sharing in `MergeColumns`, speeding up 10M-row `window_moving_average` by ~4.3x and `window_rank` by ~2.0x

# 0.1.27 (December 22nd, 2026)

### Added

- cluster: propagate `async_insert` settings across routed inserts and broadcast `SYSTEM FLUSH ASYNC INSERT QUEUE` to all shards
- http: accept any query setting as URL query parameters and map queue full/timeout errors to `503`/`504`
- server: add `<async_insert>` configuration in `config.xml` and 6 `async_insert*` query settings
- sql: add asynchronous insert buffering (`async_insert`), `INSERT ... SETTINGS`, and `SYSTEM FLUSH ASYNC INSERT QUEUE`
- system: add `system.async_inserts` table

# 0.1.26 (December 22nd, 2026)

### Added

- cli: add `coordinator-db ping` health probe subcommand with `--url`, `--addr`, `--tcp`, `--config`, and `--timeout`
- cluster: add `<secret_file>`, `${ENV_VAR}` expansion in `<self><id>`/`<self><address>`, and automatic self-exclusion in `<nodes>`

### Security

- build: switch release Docker runtime to distroless Chainguard (`10001:10001`), use `ping` for health checks, and add Trivy vulnerability gating in releases

# 0.1.25 (December 22nd, 2026)

### Added

- sql: add Cost-Based Optimizer (CBO) with cardinality estimation and DP/greedy join reordering (`enable_cbo`, `enable_join_reordering`)
- sql: add runtime Bloom, exact-set, and Min/Max join filters pushed into `MergeColumns`, `Memory`, `VectorStore`, and remote shards (`enable_runtime_bloom_filters`, `runtime_filter_max_bytes`)
- sql: display estimated rows and runtime filter build/apply annotations in `EXPLAIN`

### Changed

- sql: upgrade window ranking (`rank`, `dense_rank`, `percent_rank`, `cume_dist`) and bounded `Float64` sliding `ROWS` `sum`/`avg` to O(N) execution

# 0.1.24 (December 19th, 2026)

### Added

- backup: upgrade offline backup manifest to JSON (`CDBBACKUP3`) with durable local blob download, `--remote-prefix` server-side `CopyObject`, `--remote-connection` cross-bucket DR, and `--base-backup` incremental deduplication
- docs: add Go client guide for `coordinatordb/coordinatordb-go`

### Fixed

- backup: preserve remote S3/R2 blobs during offline `backup` and isolate restored metadata from live bucket `_meta/latest.json` and `gc_queue`

# 0.1.23 (December 19th, 2026)

### Added

- cli: show user, database, TLS status, and version-mismatch warnings in the `client` startup banner
- http: add stateful HTTP sessions (`session_id`, `session_timeout`, `session_check`, `session_close`, `X-CoordinatorDB-In-Transaction`) for multi-request transactions, savepoints, and temporary tables
- server: log host CPU, memory, caches, config path, auth count, catalog load time, disk capacity, and operational warnings on startup

# 0.1.22 (December 19th, 2026)

### Added

- build: automate Homebrew tap updates on stable releases
- docs: add Homebrew, JDBC driver, DataGrip, and DBeaver guides
- functions: add `version()`, `current_user()`, `uptime()`, `host_name()`, `current_schema()`, `database()`, and `connection_id()`, and make `current_database()` case-insensitive

### Fixed

- cluster: return `NO_METASTORE_QUORUM` instead of raw transport errors when forwarding writes without a reachable Raft leader or quorum

# 0.1.21 (December 17th, 2026)

### Added

- formats: add `xlsx` input and output format with `xlsx_sheet`, `xlsx_range`, `xlsx_header`, and `xlsx_skip_empty_rows` settings
- formats: add `.zip`, `.tar`, `.tar.gz`/`.tgz`, `.tar.zst`/`.tzst`, and `.7z` archive reading via `archive :: member_glob` across `url()`, `file()`, `s3()`, and `r2()`
- functions: support `parquet`, `arrow_file`, `arrow_stream`, `xlsx`, HTTP `Range` projection pushdown, and optional `compression` argument in `url()`

### Fixed

- functions: fix `map_update()` type coercion, `avgWeighted()` mixed float/integer accumulation, and deterministic sorting in `groupArrayIntersect()`
- server: install the `ring` crypto provider explicitly at startup to avoid `rustls` panics with native TLS
- sql: fix outer and `ASOF LEFT` joins on `LowCardinality` columns, nested `bm25()` in `SELECT`, comments in `INSERT ... VALUES`, UDTF/procedure arguments in table functions, and nested derived tables inside `LATERAL`
- storage: support `LowCardinality` keys and float `sum()` in `MergeColumns` projections and fix a race with retried killed mutations

# 0.1.20 (December 16th, 2026)

The license has changed from Apache License 2.0 to Elastic License 2.0 (`Elastic-2.0`).

### Added

- build: publish multi-arch (`linux/amd64`, `linux/arm64`) release Docker images to GHCR and Docker Hub
- cli: add `start`, `stop`, and `status` daemon commands with auto-recovery watchdog supervisor, exclusive PID locks, and graceful `SIGTERM`/`SIGINT` shutdown
- docs: add `AI, RAG & agents`, `Use cases`, Docker Compose, performance, data lake, SCD Type 2, and operations guides
- functions: add `^`/`**` exponentiation and `//` integer division operators, 26 scalar math functions, 13 statistical/regression aggregates, and standard aliases

### Changed

- cli: embed starter `config.xml` and `users.xml.example` templates directly in the binary
- docs: focus client guides on CLI, HTTP, and native TCP and remove embedded Rust client guides
- license: switch from Apache-2.0 to Elastic-2.0
- sql: make `round()` consistently break ties away from zero (moving banker's rounding to `round_even`/`roundbankers`), reassign `^` to exponentiation, and reassign `//` to integer division

### Removed

- build: remove Knope and changesets release tooling

### Fixed

- cluster: fix distributed shuffle projection register masking, `OnNodeError::Fail` Raft DDL reachability checks, and DAG replica failover retries
- sql: restore `ORDER BY ... COLLATE 'locale'` grammar

### Security

- build: replace unmaintained `rustls-pemfile` with `rustls::pki_types::pem::PemObject` and upgrade dependencies to resolve `cargo-deny` advisories

# 0.1.19 (December 15th, 2026)

### Added

- functions: add `int_div` and 8 statistical random distribution functions (`random_float64`, `random_uniform`, `random_normal`, `random_exponential`, `random_poisson`, `random_bernoulli`, `random_binomial`, `random_zipf`)

### Fixed

- sql: stop constant-folding zero-argument non-deterministic scalar functions across rows

# 0.1.18 (December 15th, 2026)

### Added

- benchmarks: add Dockerized PostgreSQL, QuestDB, and Qdrant benchmark adapters
- functions: add `s3()`, `r2()`, `s3Cluster()`, and `r2Cluster()` table functions with named `<connections>`, globbing, HTTP `Range` projection, virtual columns (`_file`, `_path`, `_size`), and `INSERT INTO FUNCTION` export
- search: add in-memory HNSW (`vector_similarity`) and BM25 (`full_text`) indexes for `ENGINE = Memory` with durable index persistence

### Changed

- docs: refresh `README.md` around single-binary deployment, memory footprint, and trillion-scale architecture

### Security

- security: redact inline `secret_access_key` and `session_token` credentials in server logs, `system.running_queries`, and `system.client_history`
- security: block SSRF on inline endpoints and disallow `credentials_from_env` in inline SQL

# 0.1.17 (December 14th, 2026)

### Added

- formats: add Arrow IPC, Parquet, MessagePack, and text codecs for `Bitmap`
- functions: add 27 scalar bitmap functions and 5 bitmap aggregates (`bitmap_agg`, `bitmap_union_agg`, `bitmap_union_count`, `bitmap_intersect_agg`, `bitmap_xor_agg`) with combinators and distributed execution
- types: add native 64-bit Roaring `Bitmap` data type with `.cardinality` subcolumn and `Nullable(Bitmap)`

# 0.1.16 (December 14th, 2026)

### Added

- docs: complete documentation coverage for clustering, storage policies, SQL statements, data types, functions, query settings, and error codes
- storage: add compute-storage separation over AWS S3, S3-compatible stores, and Cloudflare R2 with a persistent 16-sharded local NVMe block cache
- storage: add `hot -> cold` multi-volume spillover, remote `_meta/` cold-start recovery, zero-copy shared-bucket replication, `system.storage_cache`, `SYSTEM DROP FILESYSTEM CACHE`, and `SYSTEM SYNC STORAGE METADATA`

### Changed

- tx: enlist remote shard primaries lazily on first statement access instead of eagerly on `BEGIN`

# 0.1.15 (December 14th, 2026)

### Added

- benchmarks: add 100M-row preset (`--100m`), chunked streaming CSV loader, and DuckDB CLI adapter (`--duckdb`)
- build: add `Dockerfile`, `docker-compose.yml`, `SECURITY.md`, `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`, and issue/PR templates
- cluster: add compressed columnar inter-shard transport (protocol v17) and distributed MPP shuffle joins and aggregations
- cluster: add multi-stage distributed DAG planner and executor (protocol v19) with `distributed_execution_mode` and distributed `EXPLAIN`
- cluster: add embedded Raft metastore (protocol v18) for linearizable DDL, dynamic topology (`SYSTEM ADD/REMOVE NODE`), automatic shard failover (`SYSTEM FAILOVER SHARD`), and `system.metastore`
- storage: add physical `PARTITION BY` for `MergeColumns` with partition pruning and `DROP`/`DETACH`/`ATTACH`/`MOVE PARTITION` and `OPTIMIZE TABLE ... PARTITION`
- tx: add distributed ACID transactions via Presumed-Abort 2PC over Raft (protocol v20) with `SAVEPOINT`, 0PC/1PC fast paths, crash recovery, and `system.distributed_transactions`

### Changed

- cluster: stream distributed query results, `INSERT ... SELECT`, and CTAS with O(1) coordinator buffering and offload `WINDOW`, `QUALIFY`, `LIMIT BY`, `GROUPING SETS`, and set operations to shards
- server: unify native TCP/TLS, HTTP, Playground, and cluster RPCs onto a shared Tokio async I/O runtime and bounded SQL worker pool
- sql: add fused join-aggregate push-probe, two-stage leading-column ranked Top-N pruning, maskless numeric `PREWHERE`, vectorized `Tuple IN`, composite temporal joins, and faster grouped moment statistics

### Fixed

- cluster: harden Raft WAL/snapshots, 2-node split-brain prevention, epoch fencing, replication failback, shuffle hashing, and dedicated internal cluster worker lanes
- sql: preserve outer `PREWHERE` predicates pushed into views and derived tables
- storage: harden `PARTITION BY` crash recovery, partition ID hashing, transactional partition updates, and pruning soundness

# 0.1.14 (December 13th, 2026)

### Added

- functions: add 44 geospatial (GIS) and H3 hexagonal indexing functions with WKT and GeoJSON codecs
- functions: add `time_bucket`, `tumble_start`/`tumble_end`, `hop_start`/`hop_end`, `retention`, `window_funnel`, `sequence_match`, `sequence_count`, and `sequence_next_node`
- sql: add `QUALIFY`, `LIMIT BY`, `DISTINCT ON`, `* EXCLUDE`/`* REPLACE`, `WITH TIES`, `PIVOT`/`UNPIVOT`, and `SAMPLE`/`SAMPLE BY`
- sql: add `GROUPING SETS`, `ROLLUP`, `CUBE`, `WITH TOTALS`, `grouping()`, ordered aggregates, `percentile_cont`, `percentile_disc`, and `mode`
- sql: add `ASOF [LEFT] JOIN`, `LATERAL`, `ARRAY JOIN`, `RIGHT SEMI`/`ANTI` joins, window `EXCLUDE`/`IGNORE NULLS`, bitwise operators, ICU `COLLATE`, and recursive `UNION DISTINCT`
- sql: add `TEMPORARY FUNCTION`, SQL table functions (UDTF), and SQL user-defined aggregates (UDAF)
- sql: add `TEMPORARY VIEW`, `MATERIALIZED VIEW` (incremental and refreshable), `REFRESH MATERIALIZED VIEW`, `SYSTEM PAUSE/RESUME REFRESH`, and `system.materialized_view_refreshes`
- sql: add `UPDATE ... FROM`, `DELETE ... USING`, `ON CONFLICT`, `REPLACE INTO`, `MERGE INTO`, `INSERT ... DEFAULT VALUES`, `RETURNING`, and `allow_unfiltered_mutations`
- sql: add `PREPARE`/`EXECUTE`/`DEALLOCATE` with typed bind parameters across native TCP (protocol v16) and HTTP
- sql: add persistent and temporary sequences, `AUTO_INCREMENT`, `GENERATED AS IDENTITY`, `SERIAL` types, `nextval`/`currval`/`lastval`/`setval`, and `system.sequences`
- sql: add SQL triggers (`CREATE`/`DROP`/`ENABLE`/`DISABLE TRIGGER`, `system.triggers`) and stored procedures (`CREATE`/`DROP PROCEDURE`, `CALL`, `DO`, `system.procedures`)
- sql: add `ORDER BY ... WITH FILL` gap filling with `INTERPOLATE` and `LOCF`

### Fixed

- cluster: cap protocol v16 query parameters at `65_535`, route persistent UDAFs and sequences through distributed execution, and guard unsupported multi-shard DML constructs
- sql: fix trigger/procedure/MV edge cases, `WITH FILL` partition resets, `LATERAL`/`ASOF JOIN` outer column scoping, `percentile_cont` stability, `time_bucket` alignment, and memory/deadline checks
- storage: preserve staged parts across `SAVEPOINT`s, enforce concurrent mutation `TRANSACTION_CONFLICT` checks, and clean up failed staged sequences, triggers, and renames

# 0.1.13 (December 11th, 2026)

### Added

- cluster: add full distributed SQL execution across shards supporting `JOIN`, `WITH`, `WITH RECURSIVE`, subqueries, windows, set operations, views, and CTAS over streaming protocol v15
- tx: add multi-statement ACID transactions (`BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`, `SET TRANSACTION`) with MVCC Snapshot Isolation, transactional DDL, and `system.transactions`

### Fixed

- sql: fix join cost short-circuiting when the left child has no cost estimate
- storage: isolate storage engine replication and bootstrap hooks behind the storage engine trait
- types: preserve raw NUL padding when casting `FixedString` to `Variant`

# 0.1.12 (December 10th, 2026)

### Added

- formats: add Arrow IPC, Parquet, NumPy, Protobuf, MessagePack, CSV, TSV, JSON Lines, and binary support for `Float16`
- types: add native IEEE 754 `Float16` type with `to_float16*`, `QBit(Float16, D)`, and HNSW indexes over `Array(Float16)`

# 0.1.11 (December 10th, 2026)

### Added

- cluster: add per-shard primary-owned hybrid-log replication (protocol v14) with `async`/`semi_sync` modes, online snapshot bootstrap, lag-aware `read_preference`, `SYSTEM PROMOTE/SYNC/PAUSE/RESUME`, and `system.replication_status`

# 0.1.10 (December 10th, 2026)

### Added

- sql: add global SQL user-defined scalar functions (`CREATE`/`DROP`/`SHOW CREATE`/`EXISTS FUNCTION`) with durable persistence and cluster DDL broadcast

# 0.1.9 (December 10th, 2026)

### Fixed

- cluster: fix distributed `GROUP BY` ordinals, 256-bit/Decimal aggregate merging, CTE local-only routing, and UTF-8 node status truncation
- formats: fix Arrow/Parquet projections, UUID endianness, CRLF CSV framing, `VALUES` comments, `LowCardinality(Nullable)` decoding, and `generateRandom` with `Nested`
- functions: fix array, bitwise, string, formatting, temporal/TZif, hashing, `extract_json`, and `Int256` edge cases
- playground: enforce `file()` glob isolation, session/upload locking, and per-WebSocket UTF-8 decoding
- sql: fix nested aggregate classification, accumulator heap tracking, `uniqExact`/`argMin`/`argMax` NULL handling, outer/anti join EOF draining, correlated subqueries, index pruning, and external aggregation spill
- storage: fix `MergeColumns` merge selection, mutation patches, ranked top-K late materialization, `Memory` snapshot recovery, `ON UPDATE CASCADE`, and `TTL`/`FOREIGN KEY` validation

### Security

- security: enforce coordinator-side RBAC on distributed `INSERT`, `UPDATE`, `DELETE`, and `CHANGE TABLE` before forwarding to shards
- security: replace unchecked unsafe byte-slice cast in columnar buffers with `bytemuck`
- security: cap recursive regex group nesting depth at 256 to prevent stack overflows

# 0.1.8 (December 10th, 2026)

### Added

- cluster: add masterless multi-node `<nodes>` configuration with per-shard replicas, shared-secret auth, placement policies, replica read fallback, parallel DDL/DML broadcast, and `system.nodes`

### Changed

- server: reorganize `config.xml` into top-level sections and redesign `users.xml` with fail-closed default access and SHA-256 passwords
- storage: split per-database storage into `<db>-head.cdb` metadata/WAL and rolling `<db>-data-N.cdb` data segments anchored on `system-head.cdb`

# 0.1.7 (December 9th, 2026)

### Added

- cli: add `coordinator-db init` command to generate starter `config.xml` and `users.xml.example` and log a hint when running without `config.xml`

### Fixed

- functions: fix `file()` glob resolution when `user_files` does not exist yet

# 0.1.6 (December 8th, 2026)

### Added

- docs: add interactive glossary tooltips, parameter fields, and collapsible accordions

### Changed

- build: format workspace Rust files with `rustfmt`

# 0.1.5 (December 8th, 2026)

### Added

- build: ignore local agent files, traces, `/knowledge/`, and `/plans/` in `.gitignore`
- build: add pre-commit changelog hook (removed in `0.1.20`)

### Changed

- build: build Linux release binaries in `manylinux_2_28` containers for glibc 2.28 compatibility and use versionless release archive names

### Fixed

- docs: fix introductory documentation copy
