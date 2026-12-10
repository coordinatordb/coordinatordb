<div align="center">
  <img alt="CoordinatorDB logo" src=".github/assets/logo.png" width="600">
</div>

<h3 align="center">Built for trillions of values. Plain SQL. The whole database in a single file.</h3>

<p align="center">
  <a href="https://github.com/coordinatordb/coordinatordb/actions/workflows/release.yml"><img src="https://github.com/coordinatordb/coordinatordb/actions/workflows/release.yml/badge.svg" alt="Release Workflow"></a>
  <a href="https://github.com/coordinatordb/coordinatordb/releases"><img src="https://img.shields.io/github/v/release/coordinatordb/coordinatordb?color=brightgreen&display_name=tag" alt="Latest Release"></a>
  <a href="https://coordinatordb.com/docs"><img src="https://img.shields.io/badge/docs-coordinatordb.com-blue" alt="Documentation"></a>
</p>

## Trillions of values, one single file

CoordinatorDB is a strongly typed columnar SQL database written in Rust, built to store and query trillions of values with fast analytical execution and predictable memory usage. The entire database ships in a single `coordinator-db` file — bundling the database server, native TCP and HTTP interfaces, an interactive SQL console, offline backup and point-in-time recovery, and a browser Playground. Rust applications can also embed the engine in process with no separate server to manage. It provides a rich SQL dialect including correlated subqueries, CTEs, window functions, collations, complex types (arrays, maps, tuples, nested, JSON, dynamic, and variant), and full-text and vector search.

CoordinatorDB is available as a [standalone CLI client](https://coordinatordb.com/docs/clients/cli), over [HTTP](https://coordinatordb.com/docs/clients/http) and [native TCP](https://coordinatordb.com/docs/operations/server/wire-protocol), in the embedded [browser Playground](https://coordinatordb.com/docs/clients/playground), as an [embedded Rust library](https://coordinatordb.com/docs/clients/rust-api), and through the public [MCP Documentation Server](https://coordinatordb.com/docs/clients/mcp) for AI coding assistants.

For more information on using CoordinatorDB, please refer to the [CoordinatorDB documentation](https://coordinatordb.com/docs/overview).

## Reads and writes any data

CoordinatorDB reads and streams a wide range of formats, including [CSV](https://coordinatordb.com/docs/data/formats/csv), [TSV](https://coordinatordb.com/docs/data/formats/tsv), [Parquet](https://coordinatordb.com/docs/data/formats/parquet), [JSON Lines](https://coordinatordb.com/docs/data/formats/json-lines), [Apache Arrow IPC](https://coordinatordb.com/docs/data/formats/arrow), [Protocol Buffers](https://coordinatordb.com/docs/data/formats/protobuf), [MessagePack](https://coordinatordb.com/docs/data/formats/message-pack), and [NumPy](https://coordinatordb.com/docs/data/formats/numpy), directly from local [files and globs](https://coordinatordb.com/docs/data/sources/files) or remote [HTTP(S) URLs](https://coordinatordb.com/docs/data/sources/urls) with transparent gzip and Zstandard decompression. Querying a file is as simple as calling `file()` or `url()` in the `FROM` clause:

```sql
SELECT * FROM file('orders.csv.gz', 'csv_with_column_names');
SELECT * FROM file('exports/orders_2026_*.parquet');
```

Refer to the [Data Import & Export](https://coordinatordb.com/docs/data) documentation for all supported [formats](https://coordinatordb.com/docs/data/formats) and [data sources](https://coordinatordb.com/docs/data/sources).

## Trillion-scale storage engines and search

Queries execute over typed column blocks and selection vectors across parallel worker threads, automatically [spilling to disk](https://coordinatordb.com/docs/guides/performance/external-spilling) when memory budgets tighten. Two built-in [storage engines](https://coordinatordb.com/docs/storage/engines) cover analytical and low-latency workloads: [`MergeColumns`](https://coordinatordb.com/docs/storage/engines/mergecolumns) writes sorted, compressed, immutable column parts with background merges, [projections](https://coordinatordb.com/docs/storage/projections), [TTL rules](https://coordinatordb.com/docs/storage/ttl), and [mutations](https://coordinatordb.com/docs/storage/mutations); [`Memory`](https://coordinatordb.com/docs/storage/engines/memory) keeps tables in RAM with durable snapshots and enforces `UNIQUE` and `FOREIGN KEY` [constraints](https://coordinatordb.com/docs/sql/constraints).

Data access and search are built into the engine: sparse [primary key](https://coordinatordb.com/docs/sql/indexes/primary-key) granule pruning, [`minmax`](https://coordinatordb.com/docs/sql/indexes/minmax), [`set`](https://coordinatordb.com/docs/sql/indexes/set), and [Bloom filter](https://coordinatordb.com/docs/sql/indexes/bloom-filter) skipping indexes, [`full_text`](https://coordinatordb.com/docs/sql/indexes/full-text) inverted indexes with `bm25()`, [`vector_similarity`](https://coordinatordb.com/docs/sql/indexes/vector-similarity) HNSW indexes, and [hybrid search](https://coordinatordb.com/docs/guides/search/hybrid-search) with `rrf_score()`.

## Operations and security

Production deployments are configured through `config.xml` and `users.xml` with [RBAC roles](https://coordinatordb.com/docs/operations/server/rbac), [TLS](https://coordinatordb.com/docs/operations/server/tls), structured JSON Lines [logging](https://coordinatordb.com/docs/operations/logging), [memory and concurrency limits](https://coordinatordb.com/docs/operations/limits), and offline physical [backup and point-in-time recovery](https://coordinatordb.com/docs/operations/backup-and-restore). See the [Operations Manual](https://coordinatordb.com/docs/operations) for details.

## Single-file installation

Install the single `coordinator-db` file into your current directory on macOS or Linux:

```bash
curl -fsSL https://coordinatordb.com/install | bash && ./coordinator-db --version
```

For supported platforms, options, and manual downloads, see the [installation page](https://coordinatordb.com/docs/get-started/installation) and [quickstart guide](https://coordinatordb.com/docs/get-started/quickstart).

## SQL Reference

The documentation contains a complete [SQL reference](https://coordinatordb.com/docs/sql), including [statements](https://coordinatordb.com/docs/sql/statements), [data types](https://coordinatordb.com/docs/sql/data-types), [functions](https://coordinatordb.com/docs/sql/functions), and [system tables](https://coordinatordb.com/docs/sql/system-tables).

Reusable server-wide scalar SQL functions can be defined with `CREATE [OR REPLACE] FUNCTION`, inspected via `SHOW CREATE FUNCTION`, `EXISTS FUNCTION`, and `system.sql_functions` (`function_origin = 'SQLUserDefined'`), and removed with `DROP FUNCTION`:

```sql
CREATE FUNCTION double_array AS (arr) -> array_map(x -> x * 2, arr);
SELECT double_array([1, 2, 3]);
SELECT function_name, create_statement FROM system.sql_functions WHERE function_origin = 'SQLUserDefined';
```

## Development

Building from source requires a Rust toolchain supporting the Rust 2024 edition (`cargo` and `rustc`), along with Node.js and npm for the embedded Playground frontend. On a fresh checkout, install the frontend dependencies with `npm --prefix crates/coordinator-playground/web ci`, then run `./scripts/build.sh` to bundle the Playground assets and compile the release binary at `target/release/coordinator-db`. Run `cargo test --workspace` to verify changes across all crates.

To run performance suites, execute `./benchmarks/run.sh`; see the [Benchmark Guide](benchmarks/README.md) for scenario options and profiling instructions. Please also refer to the [Architecture Overview](https://coordinatordb.com/docs/get-started/architecture) and [Changelog](https://coordinatordb.com/docs/changelog).
