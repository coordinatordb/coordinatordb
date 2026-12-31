# Changelog

## [0.1.49] - 2026-12-31

### Added

- server: add zero-downtime configuration and native TLS certificate hot reload with transactional validate-before-swap staging, automatic rollback on errors, restart-required diff warnings, external `logrotate` file reopening, and structured `"event":"reload"` audit entries:
  - `SYSTEM RELOAD CONFIG` SQL statement (requires `SYSTEM` or `ADMIN` privilege)
  - `SYSTEM RELOAD TLS` SQL statement (requires `SYSTEM` or `ADMIN` privilege)
  - `coordinatordb reload [--path PATH] [--config PATH]` CLI subcommand
  - Unix `SIGHUP` handling in `coordinatordb serve` and transparent `SIGHUP` forwarding in the watchdog supervisor without restarting the server
  - `<native><tls><reload_interval_sec>` automatic PEM content-fingerprint polling watcher with Playground CA updates and inter-node `TlsClientCache` invalidation
  - hot-reloadable `<logger>` settings (`<level>`, `<console_level>`, `<format>`, `<log>`, `<errorlog>`, `<size>`, `<count>`)
  - hot-reloadable `<security>` audit settings (`<audit_log>`, `<audit_log_size>`, `<audit_log_count>`)
  - hot-reloadable `<limits>` settings (`<max_server_memory>`, `<max_clients>`, `<max_running_queries>`, `<max_query_time_sec>`, `<max_sort_memory>`, `<max_group_by_memory>`, `<shutdown_drain_ms>`)
  - hot-reloadable transport and exporter settings (`<native><max_message_size>`, `<http><playground><max_upload_size>`, `<http><sessions>`, `<metrics><collect_connections>`, `<metrics><prometheus><require_auth>`, `<metrics><prometheus><include_tables>`)
  - `coordinatordb_config_reloads_total` Prometheus counter
  - `coordinatordb_config_last_reload_success` Prometheus gauge
  - `coordinatordb_config_last_reload_timestamp_seconds` Prometheus gauge
  - `coordinatordb_tls_certificate_not_after_timestamp_seconds` Prometheus gauge
- server: add separate unauthenticated HTTP liveness and readiness probes with explicit `Starting -> Ready -> Draining` lifecycle tracking, early probe listener startup during storage recovery, and optional `<limits><shutdown_drain_ms>` graceful drain window:
  - `GET` / `HEAD /livez` (`200 Ok.` while alive, recovering, or draining)
  - `GET` / `HEAD /readyz` (`200 Ok.` when ready; `503 Service Unavailable` with machine-readable reason while starting, draining, missing Raft metastore quorum, or in `fenced` / `bootstrapping` / `error` replication state)
  - `coordinatordb ping --live` and `coordinatordb ping --ready` CLI probe modes
  - `coordinatordb_server_ready` Prometheus readiness gauge (`0` or `1`)
- logging: add structured single-line JSON Lines logging and independent `stderr` level control under `<logger>` in `config.xml`:
  - `<format>` (`text` by default, or `json` with UTC RFC 3339 `timestamp`, `timestamp_ns`, lowercase `level`, `source`, `thread_id`, optional `query_id`, and secret-redacted `message`)
  - `<console_level>` (optional override for `stderr` severity; inherits `<level>` when omitted)
- ci: add `.github/workflows/nightly-hardening.yml` running nightly Miri and AddressSanitizer checks across core low-level crates
- metrics: add `coordinatordb_query_worker_panics_total` Prometheus counter tracking recovered panics in `main` and `internal` SQL worker lanes

### Changed

- docker: switch container `HEALTHCHECK` commands in `Dockerfile`, `Dockerfile.release`, and `docker-compose.yml` to `coordinatordb ping --ready`
- reliability: enforce `#![cfg_attr(not(test), deny(clippy::unwrap_used))]` across all 30 workspace crates (verified by `scripts/check-repo-hygiene.sh`), enable workspace-wide `clippy::undocumented_unsafe_blocks = "warn"` with `// SAFETY:` documentation on all `unsafe` blocks, and replace production `.unwrap()`, `.unwrap_err()`, and lock/writer `.expect()` calls with typed errors or panic-free handling:
  - `coordinator`
  - `coordinator-arrow`
  - `coordinator-blocks`
  - `coordinator-catalog`
  - `coordinator-cli`
  - `coordinator-cluster`
  - `coordinator-collation`
  - `coordinator-collation-gen`
  - `coordinator-columns`
  - `coordinator-engine`
  - `coordinator-exec`
  - `coordinator-expr`
  - `coordinator-fileformat`
  - `coordinator-files`
  - `coordinator-functions`
  - `coordinator-memory`
  - `coordinator-metastore`
  - `coordinator-object-store`
  - `coordinator-output`
  - `coordinator-plan`
  - `coordinator-playground`
  - `coordinator-replication`
  - `coordinator-snapshot`
  - `coordinator-sql`
  - `coordinator-storage`
  - `coordinator-storage-columnstore`
  - `coordinator-storage-memorystore`
  - `coordinator-storage-vectorstore`
  - `coordinator-system`
  - `coordinator-types`

### Fixed

- logging: apply `<logger><level>` to `stderr` output (and skip disabled-level formatting and SQL secret redaction on the query hot path) so container and server deployments configured at `information` or higher no longer emit per-query `Debug` records to `stderr`
- server: log caught `QueryWorkerPool` panic payloads to the server error log instead of silently discarding them

## [0.1.48] - 2026-12-31

### Added

- security: add automatic size-based rotation for `<security><audit_log>` with startup path-clash checks against `<logger><log>` and `<logger><errorlog>`:
  - `<audit_log_size>` (default `100M`)
  - `<audit_log_count>` (default `10`, `0` truncates in place)

### Changed

- architecture: split oversized Rust modules (5,000+ lines) into cohesive domain submodules with no behavior changes:
  - `crates/coordinator-catalog/src/atomic.rs` into `src/atomic/`
  - `crates/coordinator-cli/src/cluster_transport.rs` into `src/cluster_transport/`
  - `crates/coordinator-cli/src/protocol.rs` into `src/protocol/`
  - `crates/coordinator-cli/src/server.rs` into `src/server/`
  - `crates/coordinator-cli/tests/cli.rs` into `tests/cli/`
  - `crates/coordinator-cluster/src/coordinator.rs` into `src/coordinator/`
  - `crates/coordinator-expr/src/block_eval.rs` into `src/block_eval/`
  - `crates/coordinator-functions/src/documentation.rs` into `src/documentation/`
  - `crates/coordinator-functions/src/names.rs` into `src/names/`
  - `crates/coordinator-output/src/chart/svg.rs` into `src/chart/svg/`
  - `crates/coordinator-plan/src/compile/from.rs` into `src/compile/from/`
  - `crates/coordinator-plan/src/distributed.rs` into `src/distributed/`
  - `crates/coordinator-storage-columnstore/src/scan.rs` into `src/scan/`
  - `crates/coordinator-storage-vectorstore/src/payload_index.rs` into `src/payload_index/`
- build: centralize 31 shared external dependencies under `[workspace.dependencies]` in `Cargo.toml` and enforce workspace inheritance in `scripts/check-repo-hygiene.sh`
- repo: add `/crates/coordinator-cli/src/protocol/` ownership rule to `.github/CODEOWNERS`

## [0.1.47] - 2026-12-31

### Added

- ci: add `scripts/check-repo-hygiene.sh` to enforce `CODEOWNERS` and workspace documentation checks
- ci: scan the CI Docker image for `CRITICAL` and `HIGH` vulnerabilities with Trivy
- docker: embed BuildKit SLSA provenance and per-architecture SBOMs in multi-arch images
- docker: sign published container image digests with Sigstore Cosign and push GHCR provenance and SBOM attestations
- release: publish GitHub Artifact Attestations for release archive SLSA provenance and SBOMs
- release: publish SPDX (`coordinatordb.spdx.json`) and CycloneDX (`coordinatordb.cdx.json`) SBOMs with each GitHub release
- release: sign `SHA256SUMS.txt` keylessly with Sigstore Cosign (`SHA256SUMS.txt.sigstore.json`)
- repo: add `.github/CODEOWNERS` for area-based pull request review routing

### Changed

- docs: document all 30 workspace crates in `CONTRIBUTING.md`
- docs: document `cmake` and `pkg-config` build prerequisites in developer setup guides
- docs: fix documentation links in `README.md` and GitHub issue templates
- release: scan both `linux/amd64` and `linux/arm64` Docker images with Trivy before pushing to container registries

## [0.1.46] - 2026-12-31

### Changed

- build: add `.node-version` and align `Dockerfile` with `rust-toolchain.toml` (`1.98.1`) and Node.js (`24.24.0`)
- build: pin container base and release build images by SHA-256 digest
- ci: pin Python test decoders in `.github/requirements-ci.txt` and `cargo-deny@0.22.3`
- ci: enforce toolchain and container version consistency via `scripts/check-versions.sh`

## [0.1.45] - 2026-12-30

### Fixed

- backup: remap projection and index metadata on restore
- backup: qualify unqualified FK, view, and dictionary references on restore
- backup: block symlink escapes during local backup writes
- cli: clean up daemon process groups and preserve active transactions in tab completion
- cluster: fix Raft WAL rollback, node address updates, and failover liveness checks
- cluster: abort remote DAG waves on local stage errors
- cluster: fix distributed transaction dirty tracking and HTTP session isolation
- cluster: fix replication bootstrap fencing and epoch resets on promotion
- formats: fix `ZIP`, `NPY`, `Protobuf`, `MessagePack`, `CSV`, `XLSX`, and Arrow edge cases
- functions: fix `Decimal`, `JSON`, date/time, geo, array, and aggregate edge cases
- search: fix `VectorStore` quantizer validation, payload filters, and zero-norm search
- security: enforce `ROW POLICY` as a security barrier and block DDL and backup bypasses
- security: enforce `SETTINGS PROFILE` and `EXECUTE` on streaming and prepared queries
- security: revoke Playground sessions immediately and harden `url()` SSRF checks
- server: enforce `max_read_rows` and `max_result_rows` on distributed and streaming queries
- server: restore session settings after `ROLLBACK` and failed `COMMIT`
- sql: fix CBO semi/anti join stats and runtime filter edge cases
- sql: fix window bounds, `WITH FILL` non-finite loops, and parallel `DISTINCT` collations
- storage: fix `ColumnStore` transactional `ALTER`, uncommitted-delete extrema, and TTLs
- storage: fix `MemoryStore` snapshot visibility, cap trimming, and FK cascades
- storage: fix container WAL recovery and object-store multipart upload and cache handling
- types: fix `Decimal` overflow, `IPv6` parsing, `JSON` typed paths, and `TZif` math

## [0.1.44] - 2026-12-28

### Added

- cluster: push `FINAL` reads down to remote shards
- sql: add `SELECT ... FINAL` modifier
- sql: add `read_merged_final` query setting
- storage: add `replace` and `sum` merge modes for `ColumnStore`
- storage: preserve soft-delete tombstones across partial merges

## [0.1.43] - 2026-12-27

### Added

- cluster: propagate user identity and active roles to remote shards
- http: return `403` on policy violations and `429` on quota limits
- protocol: bump native wire protocol to v23
- security: add `ROW POLICY` row-level security
- security: add `SETTINGS PROFILE` with inheritance and limits
- security: add `QUOTA` resource limits
- server: add `max_read_rows`, `max_result_rows`, and `max_concurrent_queries` settings
- system: add `row_policies`, `settings_profiles`, `quotas`, and `quota_usage` tables

## [0.1.42] - 2026-12-27

`MergeColumns` is now `ColumnStore` and `Memory` is now `MemoryStore` (no legacy aliases).

### Changed

- storage: rename `MergeColumns` engine to `ColumnStore`
- storage: rename `Memory` engine to `MemoryStore`

## [0.1.41] - 2026-12-27

### Added

- cli: add `-h`/`--host` and `-p`/`--port` flags
- cluster: add distributed hybrid search across shards with global `rrf_score`
- cluster: add `bm25_global_idf` for cluster-wide BM25 statistics
- cluster: add two-phase payload fetch (`distributed_search_two_phase`)
- functions: add `regex_replace` and `split_part`
- functions: add `date_trunc`, `date_part`, `parse_datetime`, and `parse_datetime_or_null`
- functions: add `bool_and`, `bool_or`, `json_agg`, and `json_object_agg`
- functions: add `json_build_object`, `json_build_array`, `json_set`, and `json_remove`
- functions: add `unnest`, `json_each`, and `json_array_elements`
- protocol: bump native wire protocol to v22
- sql: add `EXTRACT(field FROM expr)` and `AS alias(c1, ...)` on table functions
- sql: show distributed search plans and timings in `EXPLAIN` and `EXPLAIN ANALYZE`

### Changed

- cli: move the short help flag from `-h` to `-?`

### Fixed

- cluster: preserve shard-local Top-K pushdown inside multi-stage DAG queries
- search: aggregate BM25 corpus statistics across all `VectorStore` segments

## [0.1.40] - 2026-12-27

Static `users.xml` authentication has been removed in favor of SQL RBAC.

### Added

- security: add `COORDINATORDB_ADMIN_USER`, `COORDINATORDB_ADMIN_PASSWORD`, and `_FILE` bootstrap env vars

### Removed

- security: remove `users.xml`, `<security><users_file>`, and the `source` column in RBAC tables

## [0.1.39] - 2026-12-27

### Added

- cluster: replicate `Argon2id` RBAC changes via the Raft metastore
- functions: add `current_roles()`
- security: add live SQL RBAC (`USER`, `ROLE`, `GRANT`, `REVOKE`, `SET ROLE`)
- security: redact passwords and hashes in logs and query history
- system: add `users`, `roles`, `role_grants`, and `grants` tables

### Changed

- security: rename the `CHANGE` privilege to `ALTER`

### Fixed

- system: stop logging spurious `SYNTAX_ERROR` entries from lossy tokenization

## [0.1.38] - 2026-12-26

`CHANGE TABLE` and `CHANGE SEQUENCE` have been replaced with `ALTER TABLE` and `ALTER SEQUENCE`.

### Changed

- sql: replace `CHANGE TABLE`/`CHANGE SEQUENCE` with `ALTER TABLE`/`ALTER SEQUENCE`
- sql: speed up top-N window and ranked scans with encoded `PREWHERE` pushdown
- system: report `"Alter"` instead of `"Change"` in `query_kind`

### Fixed

- formats: allow `protobuf_schema_directory` via OS symlink ancestors inside `user_files`

## [0.1.37] - 2026-12-26

### Changed

- build: align Node.js `24` and Rust `1.98.1`, pin CI actions, and add ARM64 CI
- build: build fresh Playground assets in releases with `--locked`

### Fixed

- cluster: fix 2-node Raft split-brain, stale snapshots, and DTX `INSERT ... SELECT` deadlocks
- cluster: defer replication bootstrap publication until SHA-256 verification
- formats: block chained decompression bombs and harden Protobuf and Arrow validation
- playground: cap WebSocket frame sizes, offload file I/O, and sanitize upload names
- security: validate connect-time DNS IPs and disable redirects in `url()` and inline `S3`/`R2`
- server: cap concurrent Prometheus scrapes and TCP connections
- sql: fix `ORDER BY ... LIMIT 0` panic and redact secrets in dollar-quoted strings
- storage: fix `Memory` MVCC ordering, `VectorStore` compaction races, and object-store fsync

## [0.1.36] - 2026-12-25

### Fixed

- backup: enforce allowlists, archive path/size guards, and atomic manifest updates
- cluster: persist replica metadata before updating memory and harden Raft failover
- formats: add bounds and overflow checks in wire, Arrow, Protobuf, XLSX, and archive readers
- security: block path traversal in replication/backups and cap replication frame sizes
- sql: fix nested lambda scoping, `EXPLAIN` CTE indexing, and `UNION ALL` filter leakage
- sql: fix `NaN`/`Inf` in sliding `Float64` windows, `NULLS` ordering, and `lag`/`lead` offsets
- storage: fix container validation, WAL recovery, atomic catalog writes, and lock release

## [0.1.35] - 2026-12-25

### Added

- backup: add online SQL `BACKUP`, `RESTORE`, and `KILL BACKUP` for `File`, `Disk`, `S3`, and `R2`
- backup: support incremental `base_backup` chains, throttling, async jobs, and CRC32C checks
- cluster: add distributed backup and restore over native protocol v21
- security: add `<backups>` allowlists and `<backup>`/`<restore>` privileges
- system: add `system.backups` table

## [0.1.34] - 2026-12-24

The executable has been renamed from `coordinator-db` to `coordinatordb`.

### Changed

- build: rename Docker entrypoint, healthcheck, and release archives to `coordinatordb`
- cli: rename binary to `coordinatordb` and PID files to `coordinatordb*.pid`

## [0.1.33] - 2026-12-24

### Added

- metrics: add dedicated Prometheus `/metrics` exporter with optional Basic Auth
- metrics: add lock-free engine, cache, spill, and query telemetry

## [0.1.32] - 2026-12-24

### Added

- storage: add `DICT`, `FSST`, `RLE`, `BITPACK`, `ALP`, and `ZSTD_DICT` column codecs
- storage: enable automatic packing and encoded `PREWHERE` pushdown on `MergeColumns`
- storage: support three-stage `CODEC(...)` pipelines and `TTL ... RECOMPRESS CODEC(ZSTD_DICT)`

## [0.1.31] - 2026-12-24

### Added

- cluster: add distributed `EXPLAIN ANALYZE` and `EXPLAIN (FORMAT JSON)` with skew warnings
- playground: add Visual Plan Explorer modal with operator tree and timing bars
- sql: add `EXPLAIN ANALYZE` and `EXPLAIN (FORMAT TREE | TEXT | JSON, IO | BUFFERS)`
- storage: report scan pruning, cache hit ratio, search, and S3/R2 I/O in `EXPLAIN ANALYZE`

## [0.1.30] - 2026-12-23

### Added

- server: add `<query_log>` config and `SYSTEM FLUSH LOGS` support
- system: add persistent `system.query_log` table

### Changed

- system: increase default `system.client_history` TTL from `30` to `180` days

## [0.1.29] - 2026-12-23

### Added

- formats: add `chart` output format with 15 chart types in Unicode text and SVG
- sql: add 14 chart query settings (`chart_kind`, `chart_render`, `max_chart_rows`, etc.)

## [0.1.28] - 2026-12-23

### Changed

- sql: execute bounded `ROW_NUMBER()` and `ROWS` top-N windows via late-materialized scans
- storage: add leading-key cutoff pruning in `MergeColumns` (~4.3x faster moving average)

## [0.1.27] - 2026-12-22

### Added

- cluster: propagate `async_insert` settings and broadcast `SYSTEM FLUSH ASYNC INSERT QUEUE`
- http: accept query settings via URL params and return `503`/`504` on queue limits
- server: add `<async_insert>` config and `async_insert*` query settings
- sql: add `async_insert` buffering, `INSERT ... SETTINGS`, and `SYSTEM FLUSH ASYNC INSERT QUEUE`
- system: add `system.async_inserts` table

## [0.1.26] - 2026-12-22

### Added

- cli: add `coordinator-db ping` health probe subcommand
- cluster: add `<secret_file>`, `${ENV_VAR}` in `<self>`, and self-exclusion in `<nodes>`

### Security

- build: switch Docker runtime to distroless Chainguard (`10001:10001`) and add Trivy checks

## [0.1.25] - 2026-12-22

### Added

- sql: add Cost-Based Optimizer (CBO) and join reordering (`enable_cbo`, `enable_join_reordering`)
- sql: add runtime Bloom, exact-set, and Min/Max join filters pushed into scans and shards
- sql: show estimated rows and runtime filters in `EXPLAIN`

### Changed

- sql: upgrade window ranking and sliding `Float64` `sum`/`avg` to O(N) execution

## [0.1.24] - 2026-12-19

### Added

- backup: upgrade offline backups to JSON (`CDBBACKUP3`) with durable S3/R2 blob modes
- docs: add Go client guide for `coordinatordb/coordinatordb-go`

### Fixed

- backup: preserve remote S3/R2 blobs during offline backup and isolate restored metadata

## [0.1.23] - 2026-12-19

### Added

- cli: show user, database, TLS status, and version mismatch in the `client` banner
- http: add stateful HTTP sessions (`session_id`, `session_timeout`, `session_close`)
- server: log CPU, memory, caches, config, auth, catalog load time, and disk warnings on startup

## [0.1.22] - 2026-12-19

### Added

- build: automate Homebrew tap updates on releases
- docs: add Homebrew, JDBC, DataGrip, and DBeaver guides
- functions: add `version()`, `current_user()`, `uptime()`, `host_name()`, `database()`, `connection_id()`

### Fixed

- cluster: return `NO_METASTORE_QUORUM` instead of raw transport errors when quorum is lost

## [0.1.21] - 2026-12-17

### Added

- formats: add `xlsx` input and output format
- formats: add `.zip`, `.tar`, `.tar.gz`, `.tar.zst`, and `.7z` archive reading via `::`
- functions: support `parquet`, `arrow_*`, `xlsx`, HTTP `Range`, and `compression` in `url()`

### Fixed

- functions: fix `map_update()`, `avgWeighted()`, and deterministic `groupArrayIntersect()`
- server: install the `ring` crypto provider at startup for native TLS
- sql: fix `LowCardinality` outer joins, nested `bm25()`, `VALUES` comments, and `LATERAL` subqueries
- storage: support `LowCardinality` keys in projections and fix killed mutation retry race

## [0.1.20] - 2026-12-16

The license has changed from Apache License 2.0 to Elastic License 2.0 (`Elastic-2.0`).

### Added

- build: publish multi-arch (`amd64`, `arm64`) Docker images to GHCR and Docker Hub
- cli: add `start`, `stop`, and `status` daemon commands with watchdog supervisor
- docs: add `AI, RAG & agents`, `Use cases`, Docker Compose, performance, and operations guides
- functions: add `^`/`**`, `//`, 26 scalar math functions, and 13 statistical aggregates

### Changed

- cli: embed starter `config.xml` and `users.xml.example` templates in the binary
- docs: remove embedded Rust client guides in favor of CLI, HTTP, and native TCP
- license: switch from Apache-2.0 to Elastic-2.0
- sql: make `round()` tie away from zero (`round_even` for banker's) and reassign `^` and `//`

### Removed

- build: remove Knope and changesets release tooling

### Fixed

- cluster: fix shuffle projection masking, Raft DDL reachability, and DAG failover retries
- sql: restore `ORDER BY ... COLLATE 'locale'` grammar

### Security

- build: replace `rustls-pemfile` with `rustls::pki_types::pem` and resolve `cargo-deny` advisories

## [0.1.19] - 2026-12-15

### Added

- functions: add `int_div` and 8 random distribution functions (`random_normal`, `random_zipf`, etc.)

### Fixed

- sql: stop constant-folding zero-argument non-deterministic functions across rows

## [0.1.18] - 2026-12-15

### Added

- benchmarks: add Dockerized PostgreSQL, QuestDB, and Qdrant adapters
- functions: add `s3()`, `r2()`, `s3Cluster()`, `r2Cluster()`, and `INSERT INTO FUNCTION`
- search: add in-memory HNSW (`vector_similarity`) and BM25 (`full_text`) indexes for `Memory`

### Changed

- docs: refresh `README.md` around single-binary deployment and memory footprint

### Security

- security: redact inline `secret_access_key` and `session_token` in logs and system tables
- security: block SSRF on inline endpoints and disallow `credentials_from_env` in inline SQL

## [0.1.17] - 2026-12-14

### Added

- formats: add Arrow IPC, Parquet, MessagePack, and text codecs for `Bitmap`
- functions: add 27 scalar bitmap functions and 5 bitmap aggregates
- types: add native 64-bit Roaring `Bitmap` type with `.cardinality` subcolumn

## [0.1.16] - 2026-12-14

### Added

- docs: complete coverage for clustering, storage policies, SQL, types, functions, and errors
- storage: add S3 and Cloudflare R2 object storage with a persistent local NVMe block cache
- storage: add `hot -> cold` spillover, zero-copy replication, and `system.storage_cache`

### Changed

- tx: enlist remote shard primaries lazily on first statement instead of on `BEGIN`

## [0.1.15] - 2026-12-14

### Added

- benchmarks: add `--100m` preset, streaming CSV loader, and `--duckdb` adapter
- build: add `Dockerfile`, `docker-compose.yml`, `SECURITY.md`, and contribution templates
- cluster: add compressed columnar inter-shard transport (protocol v17) and MPP shuffle
- cluster: add multi-stage distributed DAG planner and executor (protocol v19)
- cluster: add embedded Raft metastore (protocol v18) with dynamic nodes and shard failover
- storage: add physical `PARTITION BY` for `MergeColumns` with partition DDL and pruning
- tx: add distributed ACID transactions via Presumed-Abort 2PC over Raft (protocol v20)

### Changed

- cluster: stream distributed results, `INSERT ... SELECT`, and CTAS with O(1) buffering
- server: unify TCP, HTTP, Playground, and cluster RPCs onto a shared Tokio runtime
- sql: add fused join-aggregate push-probe, ranked Top-N pruning, and maskless `PREWHERE`

### Fixed

- cluster: harden Raft WAL/snapshots, 2-node split-brain prevention, and epoch fencing
- sql: preserve outer `PREWHERE` predicates pushed into views and derived tables
- storage: harden `PARTITION BY` crash recovery, partition hashing, and pruning

## [0.1.14] - 2026-12-13

### Added

- functions: add 44 geospatial (GIS) and H3 indexing functions with WKT and GeoJSON codecs
- functions: add `time_bucket`, `tumble_*`, `hop_*`, `retention`, `window_funnel`, and `sequence_*`
- sql: add `QUALIFY`, `LIMIT BY`, `DISTINCT ON`, `* EXCLUDE`/`* REPLACE`, `PIVOT`, and `SAMPLE`
- sql: add `GROUPING SETS`, `ROLLUP`, `CUBE`, `WITH TOTALS`, `percentile_cont`, and `mode`
- sql: add `ASOF JOIN`, `LATERAL`, `ARRAY JOIN`, window `EXCLUDE`/`IGNORE NULLS`, and `COLLATE`
- sql: add `TEMPORARY FUNCTION`, SQL table functions (UDTF), and SQL aggregates (UDAF)
- sql: add `TEMPORARY VIEW`, `MATERIALIZED VIEW`, and `REFRESH MATERIALIZED VIEW`
- sql: add `UPDATE ... FROM`, `DELETE ... USING`, `ON CONFLICT`, `REPLACE INTO`, `MERGE`, `RETURNING`
- sql: add `PREPARE`/`EXECUTE`/`DEALLOCATE` with bind parameters (protocol v16 and HTTP)
- sql: add sequences, `AUTO_INCREMENT`, `GENERATED AS IDENTITY`, and `SERIAL` types
- sql: add SQL triggers (`CREATE TRIGGER`) and stored procedures (`CREATE PROCEDURE`, `CALL`, `DO`)
- sql: add `ORDER BY ... WITH FILL` gap filling with `INTERPOLATE` and `LOCF`

### Fixed

- cluster: cap protocol v16 params at `65_535` and guard unsupported multi-shard DML
- sql: fix trigger, procedure, MV, `WITH FILL`, `LATERAL`/`ASOF`, and memory/deadline edge cases
- storage: preserve staged parts across `SAVEPOINT`s and enforce mutation conflict checks

## [0.1.13] - 2026-12-11

### Added

- cluster: add distributed SQL execution for joins, CTEs, subqueries, windows, and CTAS (v15)
- tx: add multi-statement ACID transactions with MVCC Snapshot Isolation and `SAVEPOINT`

### Fixed

- sql: short-circuit join swap when the left child has no cost estimate
- storage: move replication and bootstrap hooks behind the storage engine trait
- types: preserve raw NUL padding when casting `FixedString` to `Variant`

## [0.1.12] - 2026-12-10

### Added

- formats: add Arrow, Parquet, NumPy, Protobuf, MessagePack, CSV, TSV, and JSON support for `Float16`
- types: add native IEEE 754 `Float16` type with `QBit(Float16, D)` and HNSW support

## [0.1.11] - 2026-12-10

### Added

- cluster: add primary-owned hybrid-log replication (protocol v14) with `async`/`semi_sync` modes

## [0.1.10] - 2026-12-10

### Added

- sql: add global SQL user-defined scalar functions (`CREATE`/`DROP`/`SHOW CREATE FUNCTION`)

## [0.1.9] - 2026-12-10

### Fixed

- cluster: fix distributed `GROUP BY` ordinals, wide-int/Decimal merges, and CTE routing
- formats: fix Arrow/Parquet projections, UUID endianness, CRLF CSV, and `VALUES` comments
- functions: fix array, bitwise, string, temporal/TZif, hashing, and `extract_json` edge cases
- playground: enforce `file()` glob isolation and session/upload locking
- sql: fix nested aggregate detection, heap tracking, outer/anti join EOF, and index pruning
- storage: fix `MergeColumns` merge selection, mutation patches, and `Memory` snapshot recovery

### Security

- security: enforce coordinator-side RBAC on distributed writes and DML
- security: replace unchecked unsafe byte-slice cast in columnar buffers with `bytemuck`
- security: cap recursive regex group nesting depth at 256

## [0.1.8] - 2026-12-10

### Added

- cluster: add masterless multi-node `<nodes>` config with replicas, failover, and `system.nodes`

### Changed

- server: reorganize `config.xml` into sections and redesign `users.xml` to fail closed
- storage: split per-database storage into `<db>-head.cdb` and rolling `<db>-data-N.cdb` segments

## [0.1.7] - 2026-12-09

### Added

- cli: add `coordinator-db init` to generate starter `config.xml` and `users.xml.example`

### Fixed

- functions: fix `file()` glob resolution when `user_files` does not exist yet

## [0.1.6] - 2026-12-08

### Added

- docs: add glossary tooltips, parameter fields, and collapsible accordions

### Changed

- build: format workspace Rust files with `rustfmt`

## [0.1.5] - 2026-12-08

### Added

- build: ignore local agent files, traces, `/knowledge/`, and `/plans/` in `.gitignore`
- build: add pre-commit changelog hook (removed in `0.1.20`)

### Changed

- build: build Linux release binaries in `manylinux_2_28` with versionless archive names

### Fixed

- docs: fix introductory documentation copy
