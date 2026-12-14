<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/logo-dark.png">
    <source media="(prefers-color-scheme: light)" srcset=".github/assets/logo-light.png">
    <img alt="CoordinatorDB logo" src=".github/assets/logo-light.png" width="600">
  </picture>
</div>

<h3 align="center">Trillion-scale SQL analytics, full-text, and vector search — in one single binary.</h3>

<p align="center">
  <a href="https://github.com/coordinatordb/coordinatordb/actions/workflows/release.yml"><img src="https://img.shields.io/github/actions/workflow/status/coordinatordb/coordinatordb/release.yml?style=flat-square&label=build" alt="Build Status"></a>
  <a href="https://coordinatordb.com/docs"><img src="https://img.shields.io/badge/docs-coordinatordb.com-0A66C2?style=flat-square" alt="Documentation"></a>
  <a href="LICENSE"><img src="https://img.shields.io/github/license/coordinatordb/coordinatordb?style=flat-square" alt="Apache 2.0 License"></a>
  <a href="https://github.com/coordinatordb/coordinatordb/releases"><img src="https://img.shields.io/github/v/release/coordinatordb/coordinatordb?style=flat-square&display_name=tag" alt="Latest Release"></a>
</p>

---

Measured end-to-end over HTTP on **1,000,000 rows** (Apple Silicon):

| | | Source |
| --- | ---: | --- |
| **6-column filtered scan on a 20-column table** | **0.21 ms** | [1M benchmark](benchmarks/results/segmented-storage-1m.json) |
| **Full 1,000,000-row scan & `sum()`** | **0.54 ms** | [same run](#sub-millisecond-sql-on-1000000-rows) |
| **1,000,000-row Hash `JOIN` + `GROUP BY`** | **1.40 ms** | [same run](#sub-millisecond-sql-on-1000000-rows) |
| **1,000,000 distinct groups (`GROUP BY id`)** | **2.12 ms** | [same run](#sub-millisecond-sql-on-1000000-rows) |

## Contents

- [Why CoordinatorDB?](#why-coordinatordb)
- [Sub-Millisecond SQL on 1,000,000 Rows](#sub-millisecond-sql-on-1000000-rows)
- [Quickstart (30 seconds)](#quickstart-30-seconds)
- [Run with Docker](#run-with-docker)
- [Documentation & Interfaces](#documentation--interfaces)
- [Development](#development)
- [Community, Security & License](#community-security--license)

## Why CoordinatorDB?

| Why Switch | What You Get |
| --- | --- |
| **One binary — drag, drop, run** | No installers, no JVM, no runtime dependencies, no config zoo. Copy a single `coordinator-db` file onto any machine and you instantly have the database server, native TCP & HTTP APIs, interactive SQL CLI, browser Playground, and offline PITR backup. |
| **Blazing fast — answers before you blink** | Scan and sum 1,000,000 rows in **0.54 ms**, join 1M rows in **1.40 ms**. Vectorized parallel block execution, compressed [`MergeColumns`](https://coordinatordb.com/docs/storage/engines/mergecolumns) parts, projections, and sparse primary-key / `minmax` / `set` / Bloom skipping indexes turn minutes-long reports into instant queries. |
| **Tiny RAM footprint on every query** | Stop paying for oversized servers just to run `GROUP BY` or `ORDER BY`. Streaming columnar execution keeps per-query memory minimal, enforces hard memory budgets, and spills cleanly to disk automatically — so heavy queries finish instead of crashing with OOM. |
| **Standalone server OR embedded in your app** | Need a shared database server for your team and services? Run `coordinator-db serve`. Need zero-latency, zero-network-hop SQL right inside your application process? Embed the exact same engine as a library — no separate daemon to babysit. |
| **Scale out across servers when you grow** | Start on one laptop today and expand to multi-node sharded clusters tomorrow. Built-in distributed SQL execution, distributed ACID transactions (Presumed-Abort 2PC backed by embedded Raft), `async` and `semi_sync` per-shard replication, automatic replica read fallback, online snapshot bootstrap, RBAC `users.xml`, native TLS, and audit logs come out of the box. |
| **Replace 3 databases with 1** | Why sync data across an analytics warehouse, a full-text engine, and a vector store? Run columnar OLAP, BM25 full-text search (`bm25()`), HNSW vector search (`vector_similarity`), and hybrid RAG (`rrf_score()`) in **one SQL query** with zero sync lag. |
| **Zero-ETL over any file or URL** | Point SQL straight at local files, globs (`file()`), or remote HTTP(S) URLs (`url()`) — **Parquet, Apache Arrow IPC, CSV, TSV, JSON Lines, Protocol Buffers, MessagePack, and NumPy** with automatic gzip and Zstandard decompression. Analyze gigabytes without building a single pipeline. |
| **Full modern SQL & real ACID** | Multi-statement MVCC Snapshot Isolation (`BEGIN` / `COMMIT` / `ROLLBACK` / `SAVEPOINT`), low-latency [`Memory`](https://coordinatordb.com/docs/storage/engines/memory) tables with `UNIQUE` & `FOREIGN KEY`, analytical SQL (`PIVOT` / `UNPIVOT`, `QUALIFY`, `ASOF JOIN`, `GROUPING SETS`, `WITH FILL`, window functions, CTEs), `MERGE`, `ON CONFLICT`, Materialized Views, SQL UDFs / UDTFs / UDAFs, triggers, stored procedures, and anonymous `DO` blocks. |
| **Every data type you'll ever need** | Strongly typed, composable columns: `Int8`–`Int256`, `UInt8`–`UInt256`, `Float16`, `BFloat16`, `Float32`, `Float64`, `Decimal(P, S)`, `Bool`, `String`, `FixedString(N)`, `Enum8` / `Enum16`, `Date` / `Date32`, `Time` / `Time64`, `DateTime` / `DateTime64`, `Interval`, `UUID`, `IPv4` / `IPv6`, `Geometry`, nested `Array` / `Map` / `Tuple` / `Nested`, semi-structured `JSON` / `Variant` / `Dynamic`, plus `Nullable` and `LowCardinality`. |

## Sub-Millisecond SQL on 1,000,000 Rows

Real end-to-end median latencies measured over loopback HTTP (including full JSON Lines response streaming) on a **1,000,000-row** dataset on Apple Silicon (`aarch64`), taken directly from [segmented-storage-1m.json](benchmarks/results/segmented-storage-1m.json):

| Workload | Query | Median |
| --- | --- | ---: |
| **6-col scan on 20-col table** | `SELECT id, v01, v05, v10, v15, v19 FROM wide_events WHERE v03 > 500000 ORDER BY id LIMIT 1000` | **0.21 ms** |
| **10K primary-key range sum** | `SELECT count(), sum(value) FROM events WHERE id >= 100 AND id < 10100` | **0.29 ms** |
| **Primary-key point lookup** | `SELECT id, user_id, value FROM events WHERE id = 4242` | **0.43 ms** |
| **Filtered scan across 1M rows** | `SELECT count(), avg(value) FROM events WHERE user_id = 4242` | **0.47 ms** |
| **Full 1M-row scan & sum** | `SELECT count(), sum(value) FROM events` | **0.54 ms** |
| **1M-row `GROUP BY` (32 groups)** | `SELECT event_type, count(), avg(value) FROM events GROUP BY event_type ORDER BY event_type` | **0.56 ms** |
| **1M-row Hash `JOIN` + `GROUP BY`** | `SELECT u.region, count(), avg(e.value) FROM events e INNER JOIN users u ON e.user_id = u.id GROUP BY region ORDER BY region` | **1.40 ms** |
| **1,000,000 distinct groups** | `SELECT count(), sum(group_id) FROM (SELECT id AS group_id FROM events GROUP BY id)` | **2.12 ms** |
| **Daily time-bucket rollup** | `SELECT to_date(ts) AS day, count(), avg(value) FROM events GROUP BY day ORDER BY day` | **2.24 ms** |
| **Global Top-20 sort on 1M rows** | `SELECT id, ts, user_id, value FROM events ORDER BY value DESC, id ASC LIMIT 20` | **2.66 ms** |

Reproduce these numbers locally with `./benchmarks/run.sh` — see the [Benchmark Guide](benchmarks/README.md) for scenarios, scales, and CPU profiling options.

## Quickstart (30 seconds)

### 1. Install the single binary (macOS & Linux)

```bash
curl -fsSL https://coordinatordb.com/install | bash && ./coordinator-db --version
```

### 2. Start the server and run SQL

```bash
# Start a local server storing data in ./my-db
./coordinator-db serve --path ./my-db
```

In another terminal, open the interactive SQL client (`./coordinator-db client`) — or open the embedded **Browser Playground** at `http://127.0.0.1:24702/play` — and run analytics right away:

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

```text
+----------+------+-------+
| kind     | rows | total |
+----------+------+-------+
| purchase |    2 |  68.5 |
| signup   |    1 |   0.0 |
+----------+------+-------+
```

Or query over HTTP with `curl`, or read local and remote files directly without creating a table:

```bash
curl -sS 'http://127.0.0.1:24702/' -d "SELECT kind, sum(amount) FROM events GROUP BY kind"
```

```sql
SELECT * FROM file('orders.csv.gz', 'csv_with_column_names') LIMIT 10;
SELECT * FROM file('exports/orders_2026_*.parquet');
SELECT * FROM url('https://example.com/data.jsonl.zst');
```

### 3. Hybrid search (BM25 full-text + HNSW vector) in one SQL query

```sql
CREATE TABLE documents (
    id UInt64,
    category String,
    content String,
    embedding Array(Float32),
    INDEX idx_text content TYPE full_text('simple') GRANULARITY 1,
    INDEX idx_vec embedding TYPE vector_similarity('hnsw', 'cosine_distance', 2) GRANULARITY 1
) ENGINE = MergeColumns ORDER BY id;

INSERT INTO documents VALUES
    (1, 'engineering', 'Columnar database hybrid search', [1.0, 0.0]),
    (2, 'engineering', 'Columnar analytics at scale',     [-0.5, -0.5]),
    (3, 'guides',      'Vector similarity index guide',   [0.0, 1.0]);

WITH
    text_hits AS (
        SELECT id, bm25(content, 'columnar') AS relevance
        FROM documents ORDER BY relevance DESC LIMIT 5
    ),
    text_ranked AS (
        SELECT id, row_number() OVER (ORDER BY relevance DESC) AS rank FROM text_hits
    ),
    vector_hits AS (
        SELECT id, cosine_distance(embedding, [1.0, 0.0]) AS distance
        FROM documents ORDER BY distance ASC LIMIT 5
    ),
    vector_ranked AS (
        SELECT id, row_number() OVER (ORDER BY distance ASC) AS rank FROM vector_hits
    ),
    ranked AS (
        SELECT id, rank FROM text_ranked
        UNION ALL
        SELECT id, rank FROM vector_ranked
    )
SELECT id, sum(rrf_score(rank, 60)) AS score
FROM ranked
GROUP BY id
ORDER BY score DESC, id ASC
LIMIT 3;
```

See the [Installation Guide](https://coordinatordb.com/docs/get-started/installation) and [Quickstart](https://coordinatordb.com/docs/get-started/quickstart) for more options.

## Run with Docker

Build and start CoordinatorDB locally with Docker Compose:

```bash
docker compose up -d --build
```

Connect from a host `coordinator-db` CLI over native TCP (`127.0.0.1:24700`):

```bash
coordinator-db --tcp 'coordinatordb://default@127.0.0.1:24700/default' --query "SELECT 1"
```

Or run the CLI right inside the container:

```bash
docker compose exec coordinatordb coordinator-db client
```

> **Note on HTTP & Playground in Docker:** By design, the HTTP listener (`:24702`, including `/play`) accepts loopback addresses only so plaintext HTTP is never exposed accidentally. On Linux, you can uncomment `network_mode: host` in [docker-compose.yml](docker-compose.yml), or place a TLS-terminating reverse proxy in front of it. See the [Reverse Proxy Guide](https://coordinatordb.com/docs/operations/server/reverse-proxy).

## Documentation & Interfaces

- **Documentation:** [coordinatordb.com/docs](https://coordinatordb.com/docs/overview)
- **Clients:** [CLI](https://coordinatordb.com/docs/clients/cli) · [HTTP API](https://coordinatordb.com/docs/clients/http) · [Native TCP Protocol](https://coordinatordb.com/docs/operations/server/wire-protocol) · [Browser Playground](https://coordinatordb.com/docs/clients/playground) · [Embedded Library](https://coordinatordb.com/docs/clients/rust-api) · [MCP Docs Server](https://coordinatordb.com/docs/clients/mcp)
- **SQL Reference:** [Statements](https://coordinatordb.com/docs/sql/statements) · [Data Types](https://coordinatordb.com/docs/sql/data-types) · [Functions](https://coordinatordb.com/docs/sql/functions) · [System Tables](https://coordinatordb.com/docs/sql/system-tables)
- **Changelog:** [CHANGELOG.md](CHANGELOG.md) · [Online Changelog](https://coordinatordb.com/docs/changelog)

## Development

Building from source requires a current stable Rust toolchain (`cargo` and `rustc`), along with Node.js and npm for the embedded Playground frontend.

```bash
# Install Playground frontend dependencies
npm --prefix crates/coordinator-playground/web ci

# Build Playground assets and release binary (target/release/coordinator-db)
./scripts/build.sh

# Run the full test suite
cargo test --workspace
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for workspace layout, hooks, and pull request guidelines.

## Community, Security & License

- **Contributing:** Read [CONTRIBUTING.md](CONTRIBUTING.md) and our [Code of Conduct](CODE_OF_CONDUCT.md).
- **Security:** Please report security vulnerabilities privately following [SECURITY.md](SECURITY.md).
- **License:** CoordinatorDB is licensed under the [Apache License 2.0](LICENSE).
