<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/logo-dark.png">
    <source media="(prefers-color-scheme: light)" srcset=".github/assets/logo-light.png">
    <img alt="CoordinatorDB" src=".github/assets/logo-light.png" width="520">
  </picture>
</p>

<h3 align="center">
  High-performance columnar SQL database for trillions of rows — one single file, minimal RAM
</h3>

<p align="center">
  <a href="https://github.com/coordinatordb/coordinatordb/actions/workflows/release.yml"><img src="https://img.shields.io/github/actions/workflow/status/coordinatordb/coordinatordb/release.yml?style=flat-square&label=build" alt="Build Status"></a>
  <a href="https://coordinatordb.com"><img src="https://img.shields.io/badge/docs-coordinatordb.com-0A66C2?style=flat-square" alt="Documentation"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Elastic%202.0-0A66C2?style=flat-square" alt="Elastic License 2.0"></a>
  <a href="https://github.com/coordinatordb/coordinatordb/releases"><img src="https://img.shields.io/github/v/release/coordinatordb/coordinatordb?style=flat-square&display_name=tag" alt="Latest Release"></a>
</p>

**CoordinatorDB** is a **columnar SQL database** written in Rust to store and query **trillions of records** with sub-millisecond latency on modest hardware.

The entire database ships as **one executable file (`coordinatordb`)** with no external runtime, installers, or background dependencies. Run it as a **standalone server** for teams and services, or scale it out into a multi-node cluster.

Every layer is engineered for speed and low memory: vectorized parallel block execution scans and sums 100,000,000 rows in **23.9 ms** and joins 100,000,000 rows in **40.8 ms**, while strict RAM budgets and automatic disk spilling keep heavy workloads fast and OOM-free. See [Benchmarks](#benchmarks), [benchmark docs](https://coordinatordb.com/docs/dev/benchmarks), and the [Benchmark Guide](benchmarks/README.md).

<p align="center">
  <strong>
    <a href="#quick-start">Quick Start</a> •
    <a href="#benchmarks">Benchmarks</a> •
    <a href="#core-architecture">Architecture</a> •
    <a href="#interfaces">Interfaces</a> •
    <a href="#capabilities">Capabilities</a> •
    <a href="#storage--formats">Formats & Storage</a> •
    <a href="#development">Development</a>
  </strong>
</p>

## Quick Start

### Install and Run Server

Download the single `coordinatordb` binary (macOS & Linux) and start a local database:

```bash
curl -fsSL https://coordinatordb.com/install | bash
./coordinatordb serve --path ./my-db
```

To keep it running in the background after closing your terminal (Linux & macOS):

```bash
./coordinatordb start --path ./my-db
./coordinatordb status --path ./my-db
./coordinatordb stop --path ./my-db
```

Or run via Docker (Docker Hub or `ghcr.io/coordinatordb/coordinatordb:latest`):

```bash
docker run -d -p 127.0.0.1:24700:24700 -v coordinatordb-data:/var/lib/coordinatordb coordinatordb/coordinatordb:latest
# or from the repository root:
docker compose up -d
```

Or install via [Homebrew](https://github.com/coordinatordb/homebrew-tap) (macOS & Linux), or deploy on [Kubernetes with Helm](https://github.com/coordinatordb/coordinatordb-helm):

```bash
# Homebrew
brew install coordinatordb/tap/coordinatordb
coordinatordb serve --path ./my-db

# Kubernetes (Helm)
helm install coordinatordb oci://ghcr.io/coordinatordb/charts/coordinatordb --namespace coordinatordb --create-namespace
```

Connect with the built-in SQL console (`./coordinatordb client`), open the Browser Playground at `http://127.0.0.1:24702/play`, or query over HTTP:

```sql
CREATE TABLE events (
    id UInt64,
    kind String,
    amount Float64
) ORDER BY (kind, id);

INSERT INTO events VALUES
    (1, 'signup',   0.0),
    (2, 'purchase', 49.5),
    (3, 'purchase', 19.0);

SELECT kind, count() AS rows, sum(amount) AS total
FROM events
GROUP BY kind
ORDER BY kind;
```

```bash
curl -sS 'http://127.0.0.1:24702/' -d "SELECT kind, sum(amount) FROM events GROUP BY kind"
```

HTTP listens on loopback (`127.0.0.1:24702`) by default. For production deployments with authentication and TLS, see the [Security Guide](https://coordinatordb.com/docs/operations/security/overview) and [Reverse Proxy Guide](https://coordinatordb.com/docs/server/reverse-proxy).

### Next Steps

- [Installation](https://coordinatordb.com/docs/get-started/installation) · [Kubernetes (Helm)](https://coordinatordb.com/docs/get-started/installation/kubernetes) · [`coordinatordb-helm`](https://github.com/coordinatordb/coordinatordb-helm) · [Homebrew Tap](https://github.com/coordinatordb/homebrew-tap)
- [Quickstart Tutorial](https://coordinatordb.com/docs/get-started/quickstart)
- [Full Documentation](https://coordinatordb.com/docs/overview)
- [Go Client & `database/sql` Driver](https://coordinatordb.com/docs/clients/go) · [`coordinatordb-go`](https://github.com/coordinatordb/coordinatordb-go)
- [JavaScript / TypeScript Client](https://coordinatordb.com/docs/clients/javascript) · [`coordinatordb-js`](https://github.com/coordinatordb/coordinatordb-js)
- [Rust Client](https://coordinatordb.com/docs/clients/rust) · [`coordinatordb-rs`](https://github.com/coordinatordb/coordinatordb-rs)
- [JDBC Driver & SQL IDEs](https://coordinatordb.com/docs/clients/jdbc) · [DataGrip & DBeaver Setup](https://coordinatordb.com/docs/clients/sql-ides) · [`coordinatordb-jdbc`](https://github.com/coordinatordb/coordinatordb-jdbc)
- [AI Agent Setup & MCP](https://coordinatordb.com/docs/ai/agent-setup) · [Agent Skills](https://github.com/coordinatordb/agent-skills)
- [How-to Guides](https://coordinatordb.com/docs/guides)

## Benchmarks

CoordinatorDB delivers low-latency analytical SQL on 100,000,000 rows compared to DuckDB, PostgreSQL, and QuestDB (median end-to-end query latency; lower is better):

|                       | CoordinatorDB | DuckDB     | PostgreSQL | QuestDB |
| --------------------- | ------------- | ---------- | ---------- | ------- |
| point lookup          | **0.66 ms**   | 2.88 ms    | 1.84 ms    | 47.6 ms |
| key list lookup       | **0.92 ms**   | 3.74 ms    | 1.34 ms    | 139 ms  |
| key range aggregate   | **0.97 ms**   | 4.32 ms    | 2.63 ms    | 316 ms  |
| min / max aggregate   | **1.64 ms**   | 24.2 ms    | 8.57 s     | 1.67 s  |
| keyset pagination     | **2.29 ms**   | 5.76 ms    | 2.70 ms    | 876 ms  |
| reverse key limit     | **2.79 ms**   | 18.4 ms    | 4.67 ms    | 14.5 s  |
| window running total  | **6.16 ms**   | 35.5 ms    | 110 ms     | 555 ms  |
| order & limit (top 20)| **21.8 ms**   | 62.8 ms    | 9.52 s     | 2.27 s  |
| filtered aggregate    | **22.8 ms**   | 96.8 ms    | 8.92 s     | 1.61 s  |
| full scan aggregate   | **23.9 ms**   | 67.1 ms    | 7.79 s     | 528 ms  |
| group by              | **27.8 ms**   | 111 ms     | 10.6 s     | 1.15 s  |
| time aggregate (daily)| **34.7 ms**   | 248 ms     | 10.3 s     | 2.20 s  |
| reused CTE            | **37.1 ms**   | 179 ms     | 9.68 s     | 2.97 s  |
| join + aggregate      | **40.8 ms**   | 104 ms     | 10.6 s     | 6.35 s  |
| CTE aggregate         | **54.8 ms**   | 279 ms     | 11.3 s     | 1.95 s  |
| multi-key group by    | **117 ms**    | 408 ms     | 11.8 s     | 2.22 s  |
| window rank           | 670 ms        | **264 ms** | 9.47 s     | 4.51 s  |
| window moving average | 3.84 s        | **2.18 s** | 18.4 s     | 21.2 s  |

Source code and runner for the benchmark [here](benchmarks/README.md). Results are medians over 5 runs after 1 validation warmup on 100,000,000 rows, collected on an Apple M2 Pro (12-core, 16 GiB RAM, macOS) comparing CoordinatorDB 0.1.17, DuckDB 2.0.1, PostgreSQL 17.11, and QuestDB 8.2.3.

## Core Architecture

### Vectorized Query Engine

CoordinatorDB is built from the ground up for low-latency analytical SQL:

- **Vectorized parallel execution** processes compressed columnar blocks across CPU cores without row-by-row overhead.
- **Sub-millisecond lookups & fast 100M-row scans** measured end-to-end on 100,000,000 rows (Apple M2 Pro): **0.66 ms** point lookup, **0.97 ms** key-range aggregate, **23.9 ms** full 100M-row scan & `sum()`, and **40.8 ms** 100M-row hash `JOIN` + `GROUP BY` (see [Benchmarks](#benchmarks)).
- **Skip work before reading disk**: predicate pushdown, sparse primary keys, projections, and skipping indexes (`minmax`, `set`, Bloom) prune untouched granules prior to decompression.

### Single Executable File

Everything lives inside one `coordinatordb` file: the SQL engine, server, native TCP and HTTP interfaces, interactive CLI, browser Playground, and offline backup/PITR tools. Copy one file to any server or laptop and start querying immediately.

### Minimal Memory Footprint

CoordinatorDB avoids holding entire tables or intermediate results in RAM:

- **Columnar block streaming** evaluates filters, joins, and projections in compact typed blocks.
- **Explicit memory limits** (`max_server_memory` and `max_query_memory`) bound query buffers, caches, and background merges.
- **Automatic disk spill** (`max_group_by_memory`, `max_sort_memory`) moves oversized `GROUP BY` and `ORDER BY` states to temporary disk runs, while `ORDER BY ... LIMIT N` keeps only the top `N` rows in RAM.

Read more in the [Memory & Disk Spill Guide](https://coordinatordb.com/docs/operations/performance/out-of-memory).

### Built for Trillions of Records

The [`ColumnStore`](https://coordinatordb.com/docs/sql/table-engines) storage engine organizes data into sorted, compressed immutable column parts inside rolling container files (`<db>-head.cdb` and `<db>-data-N.cdb`):

- **Read only what matters**: sparse primary keys, `PARTITION BY` pruning, projections, and skipping indexes (`minmax`, `set`, Bloom) eliminate untouched blocks before decompression.
- **Cloud-tiered storage**: store tables or spill cold partitions directly to **AWS S3, Cloudflare R2, or S3-compatible object storage**, accelerated by a persistent local LRU block cache.
- **Automated lifecycle**: background merges, TTL expiration and rollup rules, and instant partition operations (`DROP`, `DETACH`, `ATTACH`, `MOVE PARTITION`).

## Interfaces

### Native TCP & CLI

Stateful sessions over a binary protocol on port `24700` with optional TLS, supporting `USE`, `SET`, temporary tables, prepared statements, and multi-statement transactions. Use `coordinatordb client` interactively or automate scripts with `coordinatordb://` URIs. See [CLI Overview](https://coordinatordb.com/docs/clients/cli/overview) and [Wire Protocol](https://coordinatordb.com/docs/server/protocol).

### HTTP API

Stateless SQL over HTTP/1.1 (`127.0.0.1:24702`) with query parameters, streaming `INSERT`, and 20 output formats including TSV, CSV, JSON Lines, Excel (`.xlsx`), Parquet, Arrow IPC, MessagePack, and rendered charts (`chart` across 15 chart types as Unicode text on TTY or standalone SVG when redirected or over HTTP). See [HTTP API](https://coordinatordb.com/docs/server/http-api).

### Browser Playground

Every `coordinatordb serve` instance serves a built-in web SQL console at `http://127.0.0.1:24702/play` with syntax highlighting, autocomplete, persistent tab sessions, and drag-and-drop file import. See [Browser Playground](https://coordinatordb.com/docs/server/playground).

### Go Client & `database/sql` Driver

Connect Go 1.21+ applications with [`coordinatordb-go`](https://github.com/coordinatordb/coordinatordb-go) (Go standard library only): typed options, generics (`QueryAll[T]`, `QueryOne[T]`), O(1)-memory streaming batch inserts, Parquet/Arrow/XLSX export, stateful MVCC transactions, and a `database/sql` driver. See [Go Client](https://coordinatordb.com/docs/clients/go).

### JavaScript / TypeScript Client

Connect Node.js 18+, browser, Cloudflare Workers, Bun, and Deno applications with [`@coordinatordb/client`](https://github.com/coordinatordb/coordinatordb-js) (zero runtime dependencies, dual ESM + CommonJS builds, streaming cursors and batch inserts, stateful sessions, and MVCC transactions). See [JavaScript / TypeScript Client](https://coordinatordb.com/docs/clients/javascript).

### Rust Client

Connect async Rust applications with [`coordinatordb`](https://github.com/coordinatordb/coordinatordb-rs) (built on `tokio`, `hyper`, and `rustls` with `#![forbid(unsafe_code)]`, O(1) streaming, mTLS, cluster failover, and MVCC transactions). See [Rust Client](https://coordinatordb.com/docs/clients/rust).

### JDBC Driver & SQL IDEs

Connect **JetBrains DataGrip**, **DBeaver**, **Apache Spark**, **Tableau**, **Metabase**, and Java 11+ applications using the official zero-dependency [`coordinatordb-jdbc`](https://github.com/coordinatordb/coordinatordb-jdbc) driver over HTTP/HTTPS. See [JDBC Driver](https://coordinatordb.com/docs/clients/jdbc) and [SQL IDEs](https://coordinatordb.com/docs/clients/sql-ides).

## Capabilities

### Analytics, Full-Text & Vector Search

Combine columnar OLAP, native **BM25 full-text search** (`bm25()`), **HNSW vector search** (`vector_similarity`, `Float16`, `QBit`), and **Reciprocal Rank Fusion** (`rrf_score()`) inside a single SQL query — no separate search or vector database to synchronize. See [Hybrid Search](https://coordinatordb.com/docs/guides/vector-search/hybrid-search).

### Horizontal Clustering

Connect equal-peer nodes into a sharded, replicated cluster with `async` and `semi_sync` replication, an embedded **Raft metastore** for linearizable DDL and automatic failover, multi-stage distributed query execution, and distributed ACID transactions. See [Cluster & High Availability](https://coordinatordb.com/docs/cluster/overview).

### More Built-In Capabilities

- **Direct File & URL Queries** — query local files, globs (`file()`), and HTTP(S) endpoints (`url()`) without pre-loading data into a table.
- **Modern SQL** — CTEs, window functions, `QUALIFY`, `PIVOT` / `UNPIVOT`, `ASOF JOIN`, `LATERAL`, `GROUPING SETS`, `WITH FILL`, `MERGE INTO`, `ON CONFLICT`, Materialized Views, triggers, stored procedures, and SQL UDFs / UDTFs / UDAFs.
- **ACID Transactions** — multi-statement MVCC Snapshot Isolation (`BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT`) across `ColumnStore` and low-latency `MemoryStore` tables.
- **Rich Type System** — `Int8`–`Int256`, `UInt8`–`UInt256`, `Float16`, `BFloat16`, `Decimal`, `DateTime64`, `UUID`, `IPv4`/`IPv6`, `Geometry` & H3, 64-bit Roaring `Bitmap`, `Array` / `Map` / `Tuple` / `Nested`, `JSON` / `Variant` / `Dynamic`, `Nullable`, and `LowCardinality`.
- **Security & Operations** — SQL RBAC (`CREATE USER`, `CREATE ROLE`, `GRANT`, `REVOKE`, salted `Argon2id` passwords, env-based first-boot admin bootstrap), native TLS, audit logs, offline & online SQL backup & PITR, and live `system.*` introspection tables.

## Storage & Formats

CoordinatorDB reads and writes **Parquet**, **Apache Arrow IPC**, **Excel (`.xlsx`)**, **CSV**, **TSV**, **JSON Lines**, **Protocol Buffers**, **MessagePack**, and **NumPy** with automatic gzip and Zstandard decompression, renders query results directly as **charts** across 15 types including line, area, stacked area/bar, step, bar, scatter, bubble, histogram, boxplot, candlestick, pie/donut, sparkline, and heatmap (`FORMAT chart`, Unicode text on TTY and standalone SVG when redirected or over HTTP), and queries files directly inside **`.zip`**, **`.tar`**, **`.tar.gz`**, **`.tar.zst`**, and **`.7z`** archives across `url()`, `file()`, `s3()`, and `r2()`. Storage integrates natively with local disks, **AWS S3**, **Cloudflare R2**, and **MinIO / S3-compatible** buckets. See [Import & Export](https://coordinatordb.com/docs/data/overview) and [Disks & Storage Policies](https://coordinatordb.com/docs/operations/storage/disks-and-policies).

## Development

Building from source requires the Rust toolchain pinned by `rust-toolchain.toml` (`cargo`, `rustc`, `rustfmt`, and `clippy`), `cmake` and `pkg-config`, and Node.js and npm pinned by `.node-version` for the embedded Playground frontend.

```bash
# Install Playground frontend dependencies
npm --prefix crates/coordinator-playground/web ci

# Build Playground assets and release binary (target/release/coordinatordb)
./scripts/build.sh

# Run the full test suite
cargo test --workspace
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for workspace layout, hooks, and pull request guidelines.

## Community, Security & License

- **Contributing:** Read [CONTRIBUTING.md](CONTRIBUTING.md) and our [Code of Conduct](CODE_OF_CONDUCT.md).
- **Security:** Please report security vulnerabilities privately following [SECURITY.md](SECURITY.md).
- **License:** CoordinatorDB is source-available under the [Elastic License 2.0 (ELv2)](LICENSE) — free to use, modify, redistribute, and embed in commercial products, while prohibiting offering it to third parties as a hosted or managed service.

---

## Links and License

- **Database Repository**: [github.com/coordinatordb/coordinatordb](https://github.com/coordinatordb/coordinatordb)
- **Documentation**: [coordinatordb.com/docs/overview](https://coordinatordb.com/docs/overview)
- **HTTP SQL API**: [coordinatordb.com/docs/server/http-api](https://coordinatordb.com/docs/server/http-api)
- **Go Client**: [github.com/coordinatordb/coordinatordb-go](https://github.com/coordinatordb/coordinatordb-go)
- **JavaScript / TypeScript Client**: [github.com/coordinatordb/coordinatordb-js](https://github.com/coordinatordb/coordinatordb-js)
- **Rust Client**: [github.com/coordinatordb/coordinatordb-rs](https://github.com/coordinatordb/coordinatordb-rs)
- **JDBC Driver**: [github.com/coordinatordb/coordinatordb-jdbc](https://github.com/coordinatordb/coordinatordb-jdbc)
- **Helm Charts**: [github.com/coordinatordb/coordinatordb-helm](https://github.com/coordinatordb/coordinatordb-helm)
- **Homebrew Tap**: [github.com/coordinatordb/homebrew-tap](https://github.com/coordinatordb/homebrew-tap)
- **Agent Skills**: [github.com/coordinatordb/agent-skills](https://github.com/coordinatordb/agent-skills)
- **License**: [Elastic License 2.0 (ELv2)](LICENSE)
