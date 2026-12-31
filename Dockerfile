# syntax=docker/dockerfile:1.7

# Stage 1: Build the embedded Playground frontend assets so the Rust binary
# always bundles up-to-date UI files (mirroring ./scripts/build.sh).
FROM node:24.24.0-slim@sha256:57701ab7c5e907b8a28c043c4ae5dad66156fc2016bc05602f07d688cf2c0202 AS frontend

WORKDIR /src/crates/coordinator-playground/web

COPY crates/coordinator-playground/web/package.json crates/coordinator-playground/web/package-lock.json ./
RUN npm ci

COPY crates/coordinator-playground/web/ ./
RUN npm run build

# Stage 2: Compile the release coordinatordb binary and stage runtime directories.
# Uses Debian Trixie (GCC 14) so ARM64 NEON intrinsics in numkong compile cleanly.
FROM rust:1.98.1-trixie@sha256:a8a5f0a1e5fe7dfe1d352591e4a1c7dd2c08fd70475cae872cf3458ba0df0546 AS builder

RUN apt-get update \
    && apt-get install -y --no-install-recommends cmake pkg-config \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY benchmarks ./benchmarks
COPY --from=frontend /src/crates/coordinator-playground/web/dist ./crates/coordinator-playground/web/dist

RUN cargo build --release --locked -p coordinator-cli

# Stage writable runtime directories and default container configuration:
# - Stores database files in /var/lib/coordinatordb/data (mounted volume)
# - Listens on 0.0.0.0:24700 for native TCP connections
# - Keeps HTTP/Playground on loopback (127.0.0.1:24702), as enforced by design
# - Writes logs to stderr for `docker logs`
RUN mkdir -p \
        /rootfs/var/lib/coordinatordb/data \
        /rootfs/etc/coordinatordb \
        /rootfs/run/coordinatordb
RUN cat <<'EOF' > /rootfs/etc/coordinatordb/config.xml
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
RUN chmod 0644 /rootfs/etc/coordinatordb/config.xml

# Stage 3: Minimal distroless non-root runtime image (Wolfi glibc + CA bundle,
# no shell or package manager). Preserves chainguard-baselayout's /etc/passwd,
# /etc/group, /tmp (1777), and /etc/ssl/certs/ca-certificates.crt.
FROM cgr.dev/chainguard/glibc-dynamic:latest@sha256:0030f5220c09b0a47231272acc7ecf03420603cba76bc586228e2f15ea064551 AS runtime

LABEL org.opencontainers.image.title="CoordinatorDB" \
      org.opencontainers.image.description="Single-binary columnar SQL database in Rust for trillion-scale analytics, native BM25 full-text, HNSW vector, and hybrid search." \
      org.opencontainers.image.url="https://coordinatordb.com" \
      org.opencontainers.image.documentation="https://coordinatordb.com" \
      org.opencontainers.image.source="https://github.com/coordinatordb/coordinatordb" \
      org.opencontainers.image.licenses="Elastic-2.0"

COPY --from=builder --chmod=0755 /src/target/release/coordinatordb /usr/local/bin/coordinatordb
COPY --from=builder --chown=10001:10001 /rootfs/var/lib/coordinatordb /var/lib/coordinatordb
COPY --from=builder --chown=10001:10001 /rootfs/etc/coordinatordb /etc/coordinatordb
COPY --from=builder --chown=10001:10001 /rootfs/run/coordinatordb /run/coordinatordb

ENV PATH="/usr/local/bin:/usr/bin:/bin"

USER 10001:10001
WORKDIR /var/lib/coordinatordb

VOLUME ["/var/lib/coordinatordb"]

# Native TCP protocol port. HTTP (:24702) is loopback-only inside the container.
EXPOSE 24700

HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
    CMD ["/usr/local/bin/coordinatordb", "ping", "--ready", "--config", "/etc/coordinatordb/config.xml", "--timeout", "3"]

ENTRYPOINT ["/usr/local/bin/coordinatordb"]
CMD ["serve", "--config", "/etc/coordinatordb/config.xml"]
