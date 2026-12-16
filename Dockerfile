# syntax=docker/dockerfile:1.7

# Stage 1: Build the embedded Playground frontend assets so the Rust binary
# always bundles up-to-date UI files (mirroring ./scripts/build.sh).
FROM node:22-slim AS frontend

WORKDIR /src/crates/coordinator-playground/web

COPY crates/coordinator-playground/web/package.json crates/coordinator-playground/web/package-lock.json ./
RUN npm ci

COPY crates/coordinator-playground/web/ ./
RUN npm run build

# Stage 2: Compile the release coordinator-db binary.
FROM rust:1-bookworm AS builder

RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake pkg-config \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY benchmarks ./benchmarks
COPY --from=frontend /src/crates/coordinator-playground/web/dist ./crates/coordinator-playground/web/dist

RUN cargo build --release --locked -p coordinator-cli

# Stage 3: Minimal non-root runtime image.
FROM debian:bookworm-slim AS runtime

LABEL org.opencontainers.image.title="CoordinatorDB" \
      org.opencontainers.image.description="Single-binary columnar SQL database in Rust for trillion-scale analytics, native BM25 full-text, HNSW vector, and hybrid search." \
      org.opencontainers.image.url="https://coordinatordb.com" \
      org.opencontainers.image.documentation="https://coordinatordb.com" \
      org.opencontainers.image.source="https://github.com/coordinatordb/coordinatordb" \
      org.opencontainers.image.licenses="Elastic-2.0"

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 coordinator \
    && useradd --system --uid 10001 --gid coordinator --home-dir /var/lib/coordinatordb --shell /usr/sbin/nologin coordinator \
    && mkdir -p /var/lib/coordinatordb/data /etc/coordinatordb \
    && chown -R coordinator:coordinator /var/lib/coordinatordb /etc/coordinatordb

COPY --from=builder /src/target/release/coordinator-db /usr/local/bin/coordinator-db
COPY crates/coordinator-cli/templates/users.xml.example /etc/coordinatordb/users.xml.example

# Default container configuration:
# - Stores database files in /var/lib/coordinatordb/data (mounted volume)
# - Listens on 0.0.0.0:24700 for native TCP connections
# - Keeps HTTP/Playground on loopback (127.0.0.1:24702), as enforced by design
# - Writes logs to stderr for `docker logs`
RUN cat <<'EOF' > /etc/coordinatordb/config.xml
<coordinator>
  <storage>
    <data_dir>/var/lib/coordinatordb/data</data_dir>
  </storage>
  <native>
    <host>0.0.0.0</host>
    <port>24700</port>
    <max_message_size>16M</max_message_size>
  </native>
  <http>
    <enabled>true</enabled>
    <host>127.0.0.1</host>
    <port>24702</port>
    <playground>
      <enabled>true</enabled>
      <max_upload_size>1G</max_upload_size>
    </playground>
  </http>
  <logger>
    <level>information</level>
  </logger>
</coordinator>
EOF
RUN chown coordinator:coordinator /etc/coordinatordb/config.xml /etc/coordinatordb/users.xml.example

USER coordinator
WORKDIR /var/lib/coordinatordb

VOLUME ["/var/lib/coordinatordb"]

# Native TCP protocol port. HTTP (:24702) is loopback-only inside the container.
EXPOSE 24700

HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
    CMD curl -fsS http://127.0.0.1:24702/ping || exit 1

ENTRYPOINT ["/usr/local/bin/coordinator-db"]
CMD ["serve", "--config", "/etc/coordinatordb/config.xml"]
