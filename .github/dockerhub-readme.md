![CoordinatorDB](https://raw.githubusercontent.com/coordinatordb/coordinatordb/main/.github/assets/logo.png)

**[Documentation](https://coordinatordb.com/) · [GitHub](https://github.com/coordinatordb/coordinatordb) · [Releases](https://github.com/coordinatordb/coordinatordb/releases) · [Benchmarks](https://coordinatordb.com/docs/dev/benchmarks) · [Elastic License 2.0](https://github.com/coordinatordb/coordinatordb/blob/main/LICENSE)**

**CoordinatorDB** is a high-performance **columnar SQL database written in Rust** for trillion-scale analytics, native **BM25 full-text search**, **HNSW vector & hybrid search** (`rrf_score()`), and direct **Parquet / Arrow / CSV / JSON Lines / S3 / R2** queries — shipped in one single `coordinatordb` binary with minimal RAM usage and automatic disk spilling.

- **Platforms:** `linux/amd64` and `linux/arm64`
- **Runtime:** minimal distroless Wolfi/glibc runtime (`cgr.dev/chainguard/glibc-dynamic`), non-root `UID 10001`, built-in `coordinatordb ping` `HEALTHCHECK` (no shell or `curl`)
- **GHCR mirror:** `ghcr.io/coordinatordb/coordinatordb`

---

## Quick Start

Start a persistent container listening on native TCP (`127.0.0.1:24700`):

```bash
docker run -d \
  --name coordinatordb \
  -p 127.0.0.1:24700:24700 \
  -v coordinatordb-data:/var/lib/coordinatordb \
  coordinatordb/coordinatordb:latest
```

Connect with the built-in interactive SQL console:

```bash
docker exec -it coordinatordb coordinatordb client
```

Run your first query:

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

Or connect from a host `coordinatordb` CLI over native TCP:

```bash
coordinatordb \
  --tcp 'coordinatordb://default@127.0.0.1:24700/default' \
  --query "SELECT 1"
```

---

## Docker Compose

```yaml
services:
  coordinatordb:
    image: coordinatordb/coordinatordb:latest
    container_name: coordinatordb
    restart: unless-stopped
    ports:
      - "127.0.0.1:24700:24700"
    volumes:
      - coordinatordb-data:/var/lib/coordinatordb
      # - ./config.xml:/etc/coordinatordb/config.xml:ro
    # Optional: bootstrap the initial SQL RBAC administrator on first startup:
    # environment:
    #   COORDINATORDB_ADMIN_USER: admin
    #   COORDINATORDB_ADMIN_PASSWORD: change-me-in-production
    #   # Or use COORDINATORDB_ADMIN_PASSWORD_FILE=/run/secrets/admin_password
    healthcheck:
      test: ["CMD", "/usr/local/bin/coordinatordb", "ping", "--config", "/etc/coordinatordb/config.xml", "--timeout", "3"]
      interval: 15s
      timeout: 3s
      retries: 3
      start_period: 10s

volumes:
  coordinatordb-data:
```

---

## Ports, Volumes & Config

| Target | Purpose |
| --- | --- |
| `24700` (`0.0.0.0`) | Native TCP / TLS binary protocol (`coordinatordb client`, transactions, `PREPARE`) |
| `24702` (`127.0.0.1`) | Loopback-only HTTP SQL API and Playground (`/play`); put an HTTPS reverse proxy sidecar in front or use `network_mode: host` on Linux |
| `/var/lib/coordinatordb` | Persistent data volume (`.cdb` columnar containers and Raft metastore) |
| `/etc/coordinatordb/config.xml` | Server configuration (mount read-only to override) |

Before exposing port `24700` beyond `127.0.0.1`, bootstrap an SQL RBAC administrator (`COORDINATORDB_ADMIN_USER` with `COORDINATORDB_ADMIN_PASSWORD` or `COORDINATORDB_ADMIN_PASSWORD_FILE`) and enable native TLS in `config.xml`. See the [Security Guide](https://coordinatordb.com/docs/operations/security/overview) and [Reverse Proxy Guide](https://coordinatordb.com/docs/server/reverse-proxy).

---

## Supported Tags

| Tag | Description |
| --- | --- |
| `latest` | Latest stable release (`linux/amd64`, `linux/arm64`) |
| `X.Y` | Latest patch release in minor series `X.Y` |
| `X.Y.Z` | Pinned immutable release version (recommended for production) |

---

## Key Capabilities

- **Vectorized Columnar Engine** — scans and sums 100M rows in 23.9 ms, joins 100M rows in 40.8 ms, with strict RAM budgets and automatic disk spilling.
- **Native Full-Text, Vector & Hybrid Search** — combine OLAP SQL, BM25 (`bm25()`), quantized HNSW (`Float16`, `QBit`), and Reciprocal Rank Fusion (`rrf_score()`) in one query.
- **21 Built-In Data Formats** — query and export Parquet, Arrow IPC, CSV, TSV, JSON Lines, Protobuf, MessagePack, and NumPy via `file()`, `url()`, `s3()`, and `r2()`.
- **Cloud-Tiered Storage & Clustering** — spill cold partitions to AWS S3 or Cloudflare R2 with local LRU caching; scale out with an embedded Raft metastore and distributed ACID transactions.

---

## Links & License

- **Documentation:** [coordinatordb.com](https://coordinatordb.com/)
- **Source Code & Issues:** [github.com/coordinatordb/coordinatordb](https://github.com/coordinatordb/coordinatordb)
- **Benchmarks:** [coordinatordb.com/docs/dev/benchmarks](https://coordinatordb.com/docs/dev/benchmarks)
- **AI Agent Setup & MCP:** [coordinatordb.com/docs/ai/agent-setup](https://coordinatordb.com/docs/ai/agent-setup)
- **License:** [Elastic License 2.0 (ELv2)](https://github.com/coordinatordb/coordinatordb/blob/main/LICENSE)
