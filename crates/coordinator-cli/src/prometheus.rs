/*!
 * Dedicated Prometheus `/metrics` HTTP exporter speaking Prometheus Text Exposition Format 0.0.4.
 *
 * The listener binds independently of `<http>`, bypasses SQL admission limits and the SQL
 * worker pool so scrapes remain responsive under load, and runs all catalog/filesystem/OS
 * snapshot reads on Tokio's blocking pool so the async I/O reactor never stalls.
 */

use crate::CliResult;
use crate::VERSION;
use crate::connections::Connections;
use crate::error_line::OneLine;
use crate::health::ServerHealth;
use crate::http::authenticate_user_live;
use crate::http_session::HttpSessionStore;
use crate::log::Logger;
use crate::metastore::MetastoreHost;
use crate::reload::ReloadMetrics;
use crate::runtime::QueryWorkerPool;
use crate::server::{Admission, ServerAuthCounters};
use crate::tls::LiveTlsConfig;
use axum::Router;
use axum::body::Body;
use axum::extract::{ConnectInfo, Request, State};
use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::response::Response;
use coordinator::{AccessStore, ConnectionSource, Error, ErrorCode, ServerContext};
use coordinator_cluster::NodeCoordinator;
use coordinator_files::DiskType;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

/** Prometheus Text Exposition Format 0.0.4 `Content-Type` header value. */
pub(crate) const PROMETHEUS_CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/** Maximum concurrent blocking `/metrics` scrapes allowed on the shared Tokio blocking pool. */
const MAX_CONCURRENT_SCRAPES: usize = 4;

/** Maximum concurrent open TCP connections allowed on the dedicated Prometheus listener. */
const MAX_PROMETHEUS_CONNECTIONS: usize = 64;

/** Source logger for Prometheus listener lifecycle and scrape/auth diagnostics. */
const PROMETHEUS_SERVER: Logger = Logger::new("PrometheusServer");

/** Pre-formatted `le` bucket boundary labels aligned with [`coordinator::QUERY_DURATION_BUCKETS_SEC`]. */
const DURATION_BUCKET_LABELS: [&str; 14] = [
    "0.001", "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "30",
    "60",
];

/** Hot-reloadable Prometheus exporter feature flags. */
pub(crate) struct PrometheusLiveFlags {
    require_auth: AtomicBool,
    include_tables: AtomicBool,
}

impl PrometheusLiveFlags {
    pub(crate) fn new(require_auth: bool, include_tables: bool) -> Self {
        Self {
            require_auth: AtomicBool::new(require_auth),
            include_tables: AtomicBool::new(include_tables),
        }
    }

    pub(crate) fn require_auth(&self) -> bool {
        self.require_auth.load(Ordering::Acquire)
    }

    pub(crate) fn include_tables(&self) -> bool {
        self.include_tables.load(Ordering::Acquire)
    }

    pub(crate) fn update(&self, require_auth: bool, include_tables: bool) {
        self.require_auth.store(require_auth, Ordering::Release);
        self.include_tables.store(include_tables, Ordering::Release);
    }
}

/** Shared handles read on each Prometheus `/metrics` scrape. */
pub(crate) struct PrometheusState {
    pub(crate) context: Arc<ServerContext>,
    pub(crate) access: Arc<AccessStore>,
    pub(crate) health: Arc<ServerHealth>,
    pub(crate) metastore: Option<Arc<MetastoreHost>>,
    pub(crate) nodes: Option<Arc<NodeCoordinator>>,
    pub(crate) connections: Arc<Connections>,
    pub(crate) admission: Admission,
    pub(crate) auth_counters: Arc<ServerAuthCounters>,
    pub(crate) workers: Arc<QueryWorkerPool>,
    pub(crate) http_sessions: Option<Arc<HttpSessionStore>>,
    pub(crate) reload_metrics: Arc<ReloadMetrics>,
    pub(crate) live_tls: Arc<LiveTlsConfig>,
    pub(crate) path: String,
    pub(crate) flags: Arc<PrometheusLiveFlags>,
    pub(crate) start_time_seconds: f64,
}

/**
 * Dedicated Prometheus HTTP listener running on the server's shared Tokio runtime.
 *
 * Call [`shutdown`](Self::shutdown) or drop the handle to initiate graceful shutdown.
 */
pub(crate) struct PrometheusServer {
    shutdown: Option<oneshot::Sender<()>>,
}

#[derive(Clone)]
struct PrometheusRouterState {
    state: Arc<PrometheusState>,
    scrape_sem: Arc<Semaphore>,
}

#[derive(Clone, Copy)]
struct PeerAddr(SocketAddr);

impl axum::extract::connect_info::Connected<axum::serve::IncomingStream<'_, BoundedTcpListener>>
    for PeerAddr
{
    fn connect_info(stream: axum::serve::IncomingStream<'_, BoundedTcpListener>) -> Self {
        Self(*stream.remote_addr())
    }
}

struct BoundedTcpListener {
    inner: tokio::net::TcpListener,
    permits: Arc<Semaphore>,
}

struct PermitTcpStream {
    inner: tokio::net::TcpStream,
    _permit: OwnedSemaphorePermit,
}

impl tokio::io::AsyncRead for PermitTcpStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl tokio::io::AsyncWrite for PermitTcpStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

impl axum::serve::Listener for BoundedTcpListener {
    type Io = PermitTcpStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let permit = Arc::clone(&self.permits)
                .acquire_owned()
                .await
                .expect("Prometheus connection semaphore is never closed");
            match self.inner.accept().await {
                Ok((stream, addr)) => {
                    return (
                        PermitTcpStream {
                            inner: stream,
                            _permit: permit,
                        },
                        addr,
                    );
                }
                Err(error) => {
                    drop(permit);
                    PROMETHEUS_SERVER
                        .error(format_args!("Prometheus listener accept error: {error}"));
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            }
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        self.inner.local_addr()
    }
}

impl PrometheusServer {
    /**
     * Start the Prometheus `/metrics` listener on an already bound `listener`.
     *
     * # Errors
     *
     * Returns `IO_ERROR` if `listener` cannot be switched to non-blocking mode or registered
     * with the Tokio runtime.
     */
    pub(crate) fn start(
        handle: &tokio::runtime::Handle,
        listener: TcpListener,
        state: Arc<PrometheusState>,
    ) -> CliResult<Self> {
        listener.set_nonblocking(true)?;
        let _guard = handle.enter();
        let listener = tokio::net::TcpListener::from_std(listener).map_err(|error| {
            Error::from(error).with_context("cannot register Prometheus metrics listener")
        })?;
        let bounded_listener = BoundedTcpListener {
            inner: listener,
            permits: Arc::new(Semaphore::new(MAX_PROMETHEUS_CONNECTIONS)),
        };
        let router_state = PrometheusRouterState {
            state,
            scrape_sem: Arc::new(Semaphore::new(MAX_CONCURRENT_SCRAPES)),
        };
        let app = Router::new()
            .fallback(handle_request)
            .with_state(router_state);
        let (shutdown, stopped) = oneshot::channel();
        let task = handle.spawn(async move {
            let server = axum::serve(
                bounded_listener,
                app.into_make_service_with_connect_info::<PeerAddr>(),
            )
            .with_graceful_shutdown(async move {
                let _ = stopped.await;
            });
            if let Err(error) = server.await {
                PROMETHEUS_SERVER.error(format_args!("Prometheus listener failed: {error}"));
            }
        });
        drop(task);
        Ok(Self {
            shutdown: Some(shutdown),
        })
    }

    /** Trigger graceful shutdown of the Prometheus HTTP listener (idempotent). */
    pub(crate) fn shutdown(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
    }
}

impl Drop for PrometheusServer {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/** Handle all HTTP requests on the dedicated Prometheus listener. */
async fn handle_request(
    State(router_state): State<PrometheusRouterState>,
    ConnectInfo(PeerAddr(peer)): ConnectInfo<PeerAddr>,
    request: Request,
) -> Response {
    let state = &router_state.state;
    if request.uri().path() != state.path {
        return plain_response(StatusCode::NOT_FOUND, "Not Found\n");
    }
    let is_head = match *request.method() {
        Method::GET => false,
        Method::HEAD => true,
        _ => {
            let mut response =
                plain_response(StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed\n");
            response
                .headers_mut()
                .insert(header::ALLOW, HeaderValue::from_static("GET, HEAD"));
            return response;
        }
    };
    if state.flags.require_auth()
        && let Some(rejection) = authorize_scrape(state, request.headers(), peer).await
    {
        return rejection;
    }
    if is_head {
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, PROMETHEUS_CONTENT_TYPE)
            .header(header::CACHE_CONTROL, "no-store")
            .body(Body::empty())
            .expect("Prometheus HEAD response headers are valid");
    }
    let Ok(_scrape_permit) = Arc::clone(&router_state.scrape_sem).try_acquire_owned() else {
        return plain_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "Too many concurrent metrics scrapes\n",
        );
    };
    let state_for_scrape = Arc::clone(state);
    match tokio::task::spawn_blocking(move || render_metrics(&state_for_scrape)).await {
        Ok(body) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, PROMETHEUS_CONTENT_TYPE)
            .header(header::CACHE_CONTROL, "no-store")
            .body(Body::from(body))
            .expect("Prometheus GET response headers are valid"),
        Err(error) => {
            let error = Error::internal(format!("Prometheus metrics scrape task failed: {error}"));
            PROMETHEUS_SERVER.error(format_args!("{} (from {peer})", OneLine(&error)));
            plain_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!("{}\n", OneLine(&error)),
            )
        }
    }
}

/**
 * Enforce Basic authentication and admin / `SYSTEM` privilege authorization when
 * `<require_auth>true</require_auth>` is configured.
 *
 * When zero SQL users exist, loopback scrapes use anonymous `default` access (matching
 * HTTP), while non-loopback scrapes fail closed with `401 Unauthorized`.
 */
async fn authorize_scrape(
    state: &PrometheusState,
    headers: &axum::http::HeaderMap,
    peer: SocketAddr,
) -> Option<Response> {
    let peer_text = peer.to_string();
    if state.access.is_anonymous_mode() {
        if peer.ip().is_loopback() {
            return None;
        }
        state.auth_counters.record_prometheus_failure();
        let error = Error::new(
            ErrorCode::AuthenticationRequired,
            "Prometheus metrics endpoint requires configured users on non-loopback addresses",
        );
        crate::audit::authentication(
            "prometheus",
            "",
            &peer_text,
            false,
            Some(error.error_code()),
        );
        PROMETHEUS_SERVER.error(format_args!("{} (from {peer_text})", OneLine(&error)));
        return Some(unauthorized_response(&error));
    }

    let credentials = match authenticate_user_live(
        &state.access,
        state.metastore.as_ref(),
        headers,
        &peer_text,
        "prometheus",
    )
    .await
    {
        Ok(credentials) => credentials,
        Err(error) => {
            state.auth_counters.record_prometheus_failure();
            PROMETHEUS_SERVER.error(format_args!("{} (from {peer_text})", OneLine(&error)));
            if error.error_code() == ErrorCode::AccountDisabled {
                return Some(plain_response(
                    StatusCode::FORBIDDEN,
                    &format!("{}\n", OneLine(&error)),
                ));
            }
            return Some(unauthorized_response(&error));
        }
    };

    if !state.access.has_admin_or_system(&credentials.username) {
        state.auth_counters.record_prometheus_failure();
        let error = Error::new(
            ErrorCode::AccessDenied,
            "Prometheus metrics access requires admin or SYSTEM privilege",
        );
        crate::audit::authentication(
            "prometheus",
            &credentials.username,
            &peer_text,
            false,
            Some(error.error_code()),
        );
        PROMETHEUS_SERVER.error(format_args!("{} (from {peer_text})", OneLine(&error)));
        return Some(plain_response(
            StatusCode::FORBIDDEN,
            &format!("{}\n", OneLine(&error)),
        ));
    }
    None
}

fn unauthorized_response(error: &Error) -> Response {
    let mut response = plain_response(StatusCode::UNAUTHORIZED, &format!("{}\n", OneLine(error)));
    response.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        HeaderValue::from_static("Basic realm=\"CoordinatorDB\""),
    );
    response
}

fn plain_response(status: StatusCode, text: &str) -> Response {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(Body::from(text.to_owned()))
        .expect("static Prometheus error response headers are valid")
}

/** Prometheus metric family type emitted in `# TYPE` headers. */
#[derive(Clone, Copy)]
enum MetricType {
    Counter,
    Gauge,
    Histogram,
}

impl MetricType {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Counter => "counter",
            Self::Gauge => "gauge",
            Self::Histogram => "histogram",
        }
    }
}

/**
 * Pure-Rust zero-dependency encoder for Prometheus Text Exposition Format 0.0.4.
 *
 * Writes directly into a single pre-allocated `String` buffer with strict HELP and label
 * value escaping and finite/special IEEE-754 floating-point handling.
 */
struct PrometheusEncoder {
    buf: String,
}

impl PrometheusEncoder {
    fn new() -> Self {
        Self {
            buf: String::with_capacity(16 * 1024),
        }
    }

    fn finish(self) -> String {
        self.buf
    }

    /** Emit `# HELP` and `# TYPE` lines once for a metric family. */
    fn begin_family(&mut self, name: &str, kind: MetricType, help: &str) {
        self.buf.push_str("# HELP ");
        self.buf.push_str(name);
        self.buf.push(' ');
        write_escaped_help(&mut self.buf, help);
        self.buf.push_str("\n# TYPE ");
        self.buf.push_str(name);
        self.buf.push(' ');
        self.buf.push_str(kind.as_str());
        self.buf.push('\n');
    }

    /** Emit one unlabeled integer sample line. */
    fn sample_u64(&mut self, name: &str, value: u64) {
        self.buf.push_str(name);
        self.buf.push(' ');
        let _ = writeln!(self.buf, "{value}");
    }

    /** Emit one unlabeled floating-point sample line. */
    fn sample_f64(&mut self, name: &str, value: f64) {
        self.buf.push_str(name);
        self.buf.push(' ');
        write_f64(&mut self.buf, value);
        self.buf.push('\n');
    }

    /** Emit one labeled integer sample line. */
    fn sample_u64_labeled(&mut self, name: &str, labels: &[(&str, &str)], value: u64) {
        self.buf.push_str(name);
        write_labels(&mut self.buf, labels);
        self.buf.push(' ');
        let _ = writeln!(self.buf, "{value}");
    }

    /** Emit one labeled floating-point sample line. */
    fn sample_f64_labeled(&mut self, name: &str, labels: &[(&str, &str)], value: f64) {
        self.buf.push_str(name);
        write_labels(&mut self.buf, labels);
        self.buf.push(' ');
        write_f64(&mut self.buf, value);
        self.buf.push('\n');
    }

    /** Emit all `_bucket`, `_sum`, and `_count` lines for one labeled histogram series. */
    fn histogram_series(
        &mut self,
        name: &str,
        base_labels: &[(&str, &str)],
        buckets: &[u64; 14],
        count: u64,
        sum_seconds: f64,
    ) {
        for (bound_label, &cumulative) in DURATION_BUCKET_LABELS.iter().zip(buckets.iter()) {
            self.buf.push_str(name);
            self.buf.push_str("_bucket");
            write_labels_with_extra(&mut self.buf, base_labels, ("le", bound_label));
            self.buf.push(' ');
            let _ = writeln!(self.buf, "{cumulative}");
        }
        self.buf.push_str(name);
        self.buf.push_str("_bucket");
        write_labels_with_extra(&mut self.buf, base_labels, ("le", "+Inf"));
        self.buf.push(' ');
        let _ = writeln!(self.buf, "{count}");

        self.buf.push_str(name);
        self.buf.push_str("_sum");
        write_labels(&mut self.buf, base_labels);
        self.buf.push(' ');
        write_f64(&mut self.buf, sum_seconds);
        self.buf.push('\n');

        self.buf.push_str(name);
        self.buf.push_str("_count");
        write_labels(&mut self.buf, base_labels);
        self.buf.push(' ');
        let _ = writeln!(self.buf, "{count}");
    }
}

fn write_escaped_help(buf: &mut String, help: &str) {
    for ch in help.chars() {
        match ch {
            '\\' => buf.push_str("\\\\"),
            '\n' => buf.push_str("\\n"),
            _ => buf.push(ch),
        }
    }
}

fn write_escaped_label_value(buf: &mut String, value: &str) {
    for ch in value.chars() {
        match ch {
            '\\' => buf.push_str("\\\\"),
            '"' => buf.push_str("\\\""),
            '\n' => buf.push_str("\\n"),
            _ => buf.push(ch),
        }
    }
}

fn write_labels(buf: &mut String, labels: &[(&str, &str)]) {
    if labels.is_empty() {
        return;
    }
    buf.push('{');
    for (idx, (key, value)) in labels.iter().enumerate() {
        if idx > 0 {
            buf.push(',');
        }
        buf.push_str(key);
        buf.push_str("=\"");
        write_escaped_label_value(buf, value);
        buf.push('"');
    }
    buf.push('}');
}

fn write_labels_with_extra(buf: &mut String, labels: &[(&str, &str)], extra: (&str, &str)) {
    buf.push('{');
    for (idx, (key, value)) in labels.iter().enumerate() {
        if idx > 0 {
            buf.push(',');
        }
        buf.push_str(key);
        buf.push_str("=\"");
        write_escaped_label_value(buf, value);
        buf.push('"');
    }
    if !labels.is_empty() {
        buf.push(',');
    }
    buf.push_str(extra.0);
    buf.push_str("=\"");
    write_escaped_label_value(buf, extra.1);
    buf.push_str("\"}");
}

fn write_f64(buf: &mut String, value: f64) {
    if value.is_nan() {
        buf.push_str("NaN");
    } else if value.is_infinite() {
        if value.is_sign_positive() {
            buf.push_str("+Inf");
        } else {
            buf.push_str("-Inf");
        }
    } else {
        let _ = write!(buf, "{value}");
    }
}

fn disk_type_label(kind: DiskType) -> &'static str {
    match kind {
        DiskType::Local => "local",
        DiskType::ObjectStorage => "object_storage",
        DiskType::Ram => "ram",
    }
}

/** Collect all live server, engine, storage, and process snapshots and encode them in Prometheus 0.0.4 text format. */
pub(crate) fn render_metrics(state: &PrometheusState) -> String {
    let mut enc = PrometheusEncoder::new();

    // 1. Build info & uptime.
    enc.begin_family(
        "coordinatordb_build_info",
        MetricType::Gauge,
        "Build and platform metadata for the CoordinatorDB server (always 1).",
    );
    enc.sample_u64_labeled(
        "coordinatordb_build_info",
        &[
            ("version", VERSION),
            ("os", std::env::consts::OS),
            ("arch", std::env::consts::ARCH),
        ],
        1,
    );

    enc.begin_family(
        "coordinatordb_start_time_seconds",
        MetricType::Gauge,
        "Unix timestamp in seconds when the CoordinatorDB server started.",
    );
    enc.sample_f64("coordinatordb_start_time_seconds", state.start_time_seconds);

    enc.begin_family(
        "coordinatordb_uptime_seconds",
        MetricType::Gauge,
        "Elapsed time in seconds since the CoordinatorDB server started.",
    );
    enc.sample_f64(
        "coordinatordb_uptime_seconds",
        state.context.uptime_seconds(),
    );

    enc.begin_family(
        "coordinatordb_server_ready",
        MetricType::Gauge,
        "Whether the CoordinatorDB server currently passes readiness checks (1) or not (0).",
    );
    enc.sample_u64(
        "coordinatordb_server_ready",
        u64::from(state.health.readiness().ready),
    );

    let reloads = state.reload_metrics.snapshot();
    enc.begin_family(
        "coordinatordb_config_reloads_total",
        MetricType::Counter,
        "Total configuration and TLS hot-reload attempts grouped by target and outcome.",
    );
    enc.sample_u64_labeled(
        "coordinatordb_config_reloads_total",
        &[("target", "config"), ("result", "success")],
        reloads.config_success,
    );
    enc.sample_u64_labeled(
        "coordinatordb_config_reloads_total",
        &[("target", "config"), ("result", "error")],
        reloads.config_error,
    );
    enc.sample_u64_labeled(
        "coordinatordb_config_reloads_total",
        &[("target", "tls"), ("result", "success")],
        reloads.tls_success,
    );
    enc.sample_u64_labeled(
        "coordinatordb_config_reloads_total",
        &[("target", "tls"), ("result", "error")],
        reloads.tls_error,
    );

    enc.begin_family(
        "coordinatordb_config_last_reload_success",
        MetricType::Gauge,
        "Whether the most recent configuration or TLS reload succeeded (1) or failed (0).",
    );
    enc.sample_u64(
        "coordinatordb_config_last_reload_success",
        u64::from(reloads.last_reload_success),
    );

    enc.begin_family(
        "coordinatordb_config_last_reload_timestamp_seconds",
        MetricType::Gauge,
        "Unix timestamp in seconds of the most recent successful configuration or TLS reload (0 if never reloaded).",
    );
    enc.sample_u64(
        "coordinatordb_config_last_reload_timestamp_seconds",
        reloads.last_reload_timestamp_seconds,
    );

    if let Some(not_after) = state.live_tls.not_after_seconds() {
        enc.begin_family(
            "coordinatordb_tls_certificate_not_after_timestamp_seconds",
            MetricType::Gauge,
            "Unix timestamp in seconds when the active native TLS leaf certificate expires.",
        );
        enc.sample_f64(
            "coordinatordb_tls_certificate_not_after_timestamp_seconds",
            not_after as f64,
        );
    }

    let handover = state.health.handover_metrics().snapshot();
    enc.begin_family(
        "coordinatordb_shutdown_handover_total",
        MetricType::Counter,
        "Total proactive Raft leader and shard primary handover attempts during graceful drain or shutdown.",
    );
    enc.sample_u64_labeled(
        "coordinatordb_shutdown_handover_total",
        &[("kind", "raft"), ("outcome", "ok")],
        handover.raft_ok,
    );
    enc.sample_u64_labeled(
        "coordinatordb_shutdown_handover_total",
        &[("kind", "raft"), ("outcome", "skipped")],
        handover.raft_skipped,
    );
    enc.sample_u64_labeled(
        "coordinatordb_shutdown_handover_total",
        &[("kind", "raft"), ("outcome", "failed")],
        handover.raft_failed,
    );
    enc.sample_u64_labeled(
        "coordinatordb_shutdown_handover_total",
        &[("kind", "shard"), ("outcome", "ok")],
        handover.shard_ok,
    );
    enc.sample_u64_labeled(
        "coordinatordb_shutdown_handover_total",
        &[("kind", "shard"), ("outcome", "skipped")],
        handover.shard_skipped,
    );
    enc.sample_u64_labeled(
        "coordinatordb_shutdown_handover_total",
        &[("kind", "shard"), ("outcome", "failed")],
        handover.shard_failed,
    );

    if let Some(metastore) = &state.metastore {
        let (active, target, upgrade_state, meta_mixed) = metastore.upgrade_metrics_snapshot();
        let topo_mixed = state.nodes.as_ref().is_some_and(|n| n.has_mixed_versions());
        enc.begin_family(
            "coordinatordb_cluster_version_info",
            MetricType::Gauge,
            "Active and target cluster compatibility version during rolling upgrades (always 1).",
        );
        enc.sample_u64_labeled(
            "coordinatordb_cluster_version_info",
            &[
                ("active", &active),
                ("target", &target),
                ("state", upgrade_state),
            ],
            1,
        );
        enc.begin_family(
            "coordinatordb_cluster_mixed_versions",
            MetricType::Gauge,
            "Whether cluster nodes currently report mixed binary or compatibility versions (1) or are uniform (0).",
        );
        enc.sample_u64(
            "coordinatordb_cluster_mixed_versions",
            u64::from(meta_mixed || topo_mixed),
        );
    } else if let Some(nodes) = &state.nodes {
        enc.begin_family(
            "coordinatordb_cluster_mixed_versions",
            MetricType::Gauge,
            "Whether cluster nodes currently report mixed binary or compatibility versions (1) or are uniform (0).",
        );
        enc.sample_u64(
            "coordinatordb_cluster_mixed_versions",
            u64::from(nodes.has_mixed_versions()),
        );
    }

    if let Some(nodes) = &state.nodes {
        enc.begin_family(
            "coordinatordb_cluster_dag_mixed_version_fallbacks_total",
            MetricType::Counter,
            "Total distributed multi-stage DAG queries routed to Level-2 fallback during mixed-version rolling upgrades.",
        );
        enc.sample_u64(
            "coordinatordb_cluster_dag_mixed_version_fallbacks_total",
            nodes.dag_mixed_version_fallbacks(),
        );
    }

    // 2. Process OS resources.
    let proc_metrics = coordinator::process_metrics();
    if let Some(rss) = proc_metrics.resident_memory_bytes {
        enc.begin_family(
            "coordinatordb_process_resident_memory_bytes",
            MetricType::Gauge,
            "Resident memory size (RSS) of the CoordinatorDB process in bytes.",
        );
        enc.sample_u64("coordinatordb_process_resident_memory_bytes", rss);
    }
    if let Some(cpu_user) = proc_metrics.cpu_user_seconds {
        enc.begin_family(
            "coordinatordb_process_cpu_user_seconds_total",
            MetricType::Counter,
            "Total user CPU time consumed by the CoordinatorDB process in seconds.",
        );
        enc.sample_f64("coordinatordb_process_cpu_user_seconds_total", cpu_user);
    }
    if let Some(cpu_sys) = proc_metrics.cpu_system_seconds {
        enc.begin_family(
            "coordinatordb_process_cpu_system_seconds_total",
            MetricType::Counter,
            "Total system CPU time consumed by the CoordinatorDB process in seconds.",
        );
        enc.sample_f64("coordinatordb_process_cpu_system_seconds_total", cpu_sys);
    }
    if let Some(cpu_total) = proc_metrics.cpu_total_seconds() {
        enc.begin_family(
            "coordinatordb_process_cpu_seconds_total",
            MetricType::Counter,
            "Total user and system CPU time consumed by the CoordinatorDB process in seconds.",
        );
        enc.sample_f64("coordinatordb_process_cpu_seconds_total", cpu_total);
    }
    if let Some(open_fds) = proc_metrics.open_fds {
        enc.begin_family(
            "coordinatordb_process_open_fds",
            MetricType::Gauge,
            "Number of open file descriptors held by the CoordinatorDB process.",
        );
        enc.sample_u64("coordinatordb_process_open_fds", open_fds);
    }
    if let Some(max_fds) = proc_metrics.max_fds {
        enc.begin_family(
            "coordinatordb_process_max_fds",
            MetricType::Gauge,
            "Soft limit on open file descriptors for the CoordinatorDB process.",
        );
        enc.sample_u64("coordinatordb_process_max_fds", max_fds);
    }

    // 3. Tracked memory & limit.
    let mem = state.context.memory_metrics();
    enc.begin_family(
        "coordinatordb_memory_tracked_bytes",
        MetricType::Gauge,
        "Current server memory tracked by the CoordinatorDB memory tracker in bytes.",
    );
    enc.sample_u64("coordinatordb_memory_tracked_bytes", mem.used);

    enc.begin_family(
        "coordinatordb_memory_tracked_peak_bytes",
        MetricType::Gauge,
        "Peak server memory tracked by the CoordinatorDB memory tracker in bytes.",
    );
    enc.sample_u64("coordinatordb_memory_tracked_peak_bytes", mem.peak);

    enc.begin_family(
        "coordinatordb_memory_spillable_bytes",
        MetricType::Gauge,
        "Currently tracked memory eligible for spilling to disk in bytes.",
    );
    enc.sample_u64("coordinatordb_memory_spillable_bytes", mem.spillable);

    enc.begin_family(
        "coordinatordb_memory_limit_bytes",
        MetricType::Gauge,
        "Configured server memory limit in bytes (0 means unlimited).",
    );
    enc.sample_u64("coordinatordb_memory_limit_bytes", mem.limit);

    // 4. Connections, sessions, running queries, workers, admission & auth.
    enc.begin_family(
        "coordinatordb_connections_active",
        MetricType::Gauge,
        "Number of currently active client connections.",
    );
    enc.sample_u64(
        "coordinatordb_connections_active",
        state.admission.connections.active() as u64,
    );

    enc.begin_family(
        "coordinatordb_connections_limit",
        MetricType::Gauge,
        "Configured maximum simultaneous client connections.",
    );
    enc.sample_u64(
        "coordinatordb_connections_limit",
        state.admission.connections.limit() as u64,
    );

    if state.connections.is_enabled() {
        let mut by_protocol: BTreeMap<(String, &'static str), u64> = BTreeMap::new();
        by_protocol.insert(("HTTP".to_owned(), "active"), 0);
        by_protocol.insert(("HTTP".to_owned(), "idle"), 0);
        by_protocol.insert(("TCP".to_owned(), "active"), 0);
        by_protocol.insert(("TCP".to_owned(), "idle"), 0);
        for row in state.connections.snapshot() {
            let conn_state = if row.query_id.is_empty() {
                "idle"
            } else {
                "active"
            };
            *by_protocol.entry((row.protocol, conn_state)).or_insert(0) += 1;
        }
        enc.begin_family(
            "coordinatordb_connections_by_protocol",
            MetricType::Gauge,
            "Active and idle tracked client connections by protocol when collect_connections is enabled.",
        );
        for ((protocol, conn_state), count) in &by_protocol {
            enc.sample_u64_labeled(
                "coordinatordb_connections_by_protocol",
                &[("protocol", protocol.as_str()), ("state", conn_state)],
                *count,
            );
        }
    }

    enc.begin_family(
        "coordinatordb_http_sessions_active",
        MetricType::Gauge,
        "Number of currently active stateful HTTP sessions.",
    );
    enc.sample_u64(
        "coordinatordb_http_sessions_active",
        state
            .http_sessions
            .as_ref()
            .map_or(0, |sessions| sessions.active_count() as u64),
    );

    let running = state.context.running_queries_metrics();
    enc.begin_family(
        "coordinatordb_running_queries",
        MetricType::Gauge,
        "Number of SQL queries currently executing.",
    );
    enc.sample_u64("coordinatordb_running_queries", running.total as u64);

    enc.begin_family(
        "coordinatordb_running_queries_limit",
        MetricType::Gauge,
        "Configured maximum concurrent running queries (0 means unlimited).",
    );
    enc.sample_u64(
        "coordinatordb_running_queries_limit",
        state.admission.queries.limit() as u64,
    );

    let workers = state.workers.snapshot();
    enc.begin_family(
        "coordinatordb_query_workers",
        MetricType::Gauge,
        "Configured SQL worker threads by execution lane.",
    );
    enc.sample_u64_labeled(
        "coordinatordb_query_workers",
        &[("lane", "main")],
        workers.main.threads as u64,
    );
    enc.sample_u64_labeled(
        "coordinatordb_query_workers",
        &[("lane", "internal")],
        workers.internal.threads as u64,
    );

    enc.begin_family(
        "coordinatordb_query_workers_active",
        MetricType::Gauge,
        "Busy SQL worker threads currently executing statements.",
    );
    enc.sample_u64_labeled(
        "coordinatordb_query_workers_active",
        &[("lane", "main")],
        workers.main.active as u64,
    );
    enc.sample_u64_labeled(
        "coordinatordb_query_workers_active",
        &[("lane", "internal")],
        workers.internal.active as u64,
    );

    enc.begin_family(
        "coordinatordb_query_workers_queued",
        MetricType::Gauge,
        "Pending SQL jobs waiting in the worker queue.",
    );
    enc.sample_u64_labeled(
        "coordinatordb_query_workers_queued",
        &[("lane", "main")],
        workers.main.queued as u64,
    );
    enc.sample_u64_labeled(
        "coordinatordb_query_workers_queued",
        &[("lane", "internal")],
        workers.internal.queued as u64,
    );

    enc.begin_family(
        "coordinatordb_query_worker_panics_total",
        MetricType::Counter,
        "Recovered panics caught inside SQL query worker threads by execution lane.",
    );
    enc.sample_u64_labeled(
        "coordinatordb_query_worker_panics_total",
        &[("lane", "main")],
        workers.main.panics,
    );
    enc.sample_u64_labeled(
        "coordinatordb_query_worker_panics_total",
        &[("lane", "internal")],
        workers.internal.panics,
    );

    enc.begin_family(
        "coordinatordb_admission_rejections_total",
        MetricType::Counter,
        "Total requests rejected due to concurrency limits.",
    );
    enc.sample_u64_labeled(
        "coordinatordb_admission_rejections_total",
        &[("resource", "connections")],
        state.admission.connections.rejected(),
    );
    enc.sample_u64_labeled(
        "coordinatordb_admission_rejections_total",
        &[("resource", "queries")],
        state.admission.queries.rejected(),
    );

    let auth = state.auth_counters.snapshot();
    enc.begin_family(
        "coordinatordb_auth_failures_total",
        MetricType::Counter,
        "Total authentication and authorization failures by interface.",
    );
    enc.sample_u64_labeled(
        "coordinatordb_auth_failures_total",
        &[("interface", "native")],
        auth.native,
    );
    enc.sample_u64_labeled(
        "coordinatordb_auth_failures_total",
        &[("interface", "http")],
        auth.http,
    );
    enc.sample_u64_labeled(
        "coordinatordb_auth_failures_total",
        &[("interface", "node")],
        auth.node,
    );
    enc.sample_u64_labeled(
        "coordinatordb_auth_failures_total",
        &[("interface", "prometheus")],
        auth.prometheus,
    );

    // 5. Query execution, errors, latency histograms & spill.
    let qm = state.context.query_metrics();
    if !qm.queries.is_empty() {
        enc.begin_family(
            "coordinatordb_queries_total",
            MetricType::Counter,
            "Total completed SQL queries by outcome status, query kind, and client interface.",
        );
        for (key, count) in &qm.queries {
            enc.sample_u64_labeled(
                "coordinatordb_queries_total",
                &[
                    ("status", key.status),
                    ("kind", key.kind),
                    ("interface", key.interface),
                ],
                *count,
            );
        }
    }

    enc.begin_family(
        "coordinatordb_query_errors_total",
        MetricType::Counter,
        "Total failed SQL queries grouped by ErrorCategory.",
    );
    for (category, count) in &qm.errors_by_category {
        enc.sample_u64_labeled(
            "coordinatordb_query_errors_total",
            &[("category", category)],
            *count,
        );
    }

    if !qm.histograms.is_empty() {
        enc.begin_family(
            "coordinatordb_query_duration_seconds",
            MetricType::Histogram,
            "Execution duration of completed SQL queries in seconds.",
        );
        for hist in &qm.histograms {
            enc.histogram_series(
                "coordinatordb_query_duration_seconds",
                &[("kind", hist.kind), ("interface", hist.interface)],
                &hist.buckets,
                hist.count,
                hist.sum_seconds,
            );
        }
    }

    enc.begin_family(
        "coordinatordb_query_rows_read_total",
        MetricType::Counter,
        "Total table rows read across completed SQL queries.",
    );
    enc.sample_u64("coordinatordb_query_rows_read_total", qm.rows_read_total);

    enc.begin_family(
        "coordinatordb_query_bytes_read_total",
        MetricType::Counter,
        "Total bytes read across completed SQL queries.",
    );
    enc.sample_u64("coordinatordb_query_bytes_read_total", qm.bytes_read_total);

    enc.begin_family(
        "coordinatordb_query_rows_written_total",
        MetricType::Counter,
        "Total rows written across completed SQL queries.",
    );
    enc.sample_u64(
        "coordinatordb_query_rows_written_total",
        qm.rows_written_total,
    );

    enc.begin_family(
        "coordinatordb_query_bytes_written_total",
        MetricType::Counter,
        "Total bytes written across completed SQL queries.",
    );
    enc.sample_u64(
        "coordinatordb_query_bytes_written_total",
        qm.bytes_written_total,
    );

    enc.begin_family(
        "coordinatordb_spill_bytes_total",
        MetricType::Counter,
        "Total bytes spilled to temporary disk files by execution operator.",
    );
    enc.sample_u64_labeled(
        "coordinatordb_spill_bytes_total",
        &[("operator", "sort")],
        qm.spill.sort,
    );
    enc.sample_u64_labeled(
        "coordinatordb_spill_bytes_total",
        &[("operator", "sort_merge")],
        qm.spill.sort_merge,
    );
    enc.sample_u64_labeled(
        "coordinatordb_spill_bytes_total",
        &[("operator", "aggregate")],
        qm.spill.aggregate,
    );
    enc.sample_u64_labeled(
        "coordinatordb_spill_bytes_total",
        &[("operator", "other")],
        qm.spill.other,
    );

    enc.begin_family(
        "coordinatordb_spill_files_total",
        MetricType::Counter,
        "Total temporary spill files created during external query execution.",
    );
    enc.sample_u64("coordinatordb_spill_files_total", qm.spill.files_total);

    // 6. Engine in-memory caches & remote object storage caches/I/O.
    let mut engine_caches = state.context.engine_cache_stats();
    engine_caches.sort_by_key(|c| c.name);
    if !engine_caches.is_empty() {
        enc.begin_family(
            "coordinatordb_cache_bytes",
            MetricType::Gauge,
            "Current bytes stored in engine in-memory caches.",
        );
        for cache in &engine_caches {
            enc.sample_u64_labeled(
                "coordinatordb_cache_bytes",
                &[("cache", cache.name)],
                cache.used_bytes,
            );
        }

        enc.begin_family(
            "coordinatordb_cache_capacity_bytes",
            MetricType::Gauge,
            "Configured capacity of engine in-memory caches in bytes.",
        );
        for cache in &engine_caches {
            enc.sample_u64_labeled(
                "coordinatordb_cache_capacity_bytes",
                &[("cache", cache.name)],
                cache.capacity_bytes,
            );
        }

        enc.begin_family(
            "coordinatordb_cache_entries",
            MetricType::Gauge,
            "Current number of entries in engine in-memory caches.",
        );
        for cache in &engine_caches {
            enc.sample_u64_labeled(
                "coordinatordb_cache_entries",
                &[("cache", cache.name)],
                cache.entries,
            );
        }

        enc.begin_family(
            "coordinatordb_cache_hits_total",
            MetricType::Counter,
            "Total cache hits in engine in-memory caches.",
        );
        for cache in &engine_caches {
            enc.sample_u64_labeled(
                "coordinatordb_cache_hits_total",
                &[("cache", cache.name)],
                cache.hits,
            );
        }

        enc.begin_family(
            "coordinatordb_cache_misses_total",
            MetricType::Counter,
            "Total cache misses in engine in-memory caches.",
        );
        for cache in &engine_caches {
            enc.sample_u64_labeled(
                "coordinatordb_cache_misses_total",
                &[("cache", cache.name)],
                cache.misses,
            );
        }

        enc.begin_family(
            "coordinatordb_cache_evictions_total",
            MetricType::Counter,
            "Total LRU evictions in engine in-memory caches.",
        );
        for cache in &engine_caches {
            enc.sample_u64_labeled(
                "coordinatordb_cache_evictions_total",
                &[("cache", cache.name)],
                cache.evictions,
            );
        }
    }

    let files = state.context.files();
    let mut obj_caches = files.storage_cache_stats();
    obj_caches.sort_by(|a, b| a.disk_name.cmp(&b.disk_name));
    if !obj_caches.is_empty() {
        enc.begin_family(
            "coordinatordb_object_cache_bytes",
            MetricType::Gauge,
            "Current bytes stored in the local block cache for an object storage disk.",
        );
        for cache in &obj_caches {
            enc.sample_u64_labeled(
                "coordinatordb_object_cache_bytes",
                &[("disk", cache.disk_name.as_str())],
                cache.used_bytes,
            );
        }

        enc.begin_family(
            "coordinatordb_object_cache_capacity_bytes",
            MetricType::Gauge,
            "Configured maximum bytes for an object storage disk's local block cache.",
        );
        for cache in &obj_caches {
            enc.sample_u64_labeled(
                "coordinatordb_object_cache_capacity_bytes",
                &[("disk", cache.disk_name.as_str())],
                cache.max_bytes,
            );
        }

        enc.begin_family(
            "coordinatordb_object_cache_entries",
            MetricType::Gauge,
            "Current entries in an object storage disk's local block cache.",
        );
        for cache in &obj_caches {
            enc.sample_u64_labeled(
                "coordinatordb_object_cache_entries",
                &[("disk", cache.disk_name.as_str())],
                cache.entries,
            );
        }

        enc.begin_family(
            "coordinatordb_object_cache_hits_total",
            MetricType::Counter,
            "Total local block cache hits for an object storage disk.",
        );
        for cache in &obj_caches {
            enc.sample_u64_labeled(
                "coordinatordb_object_cache_hits_total",
                &[("disk", cache.disk_name.as_str())],
                cache.hits,
            );
        }

        enc.begin_family(
            "coordinatordb_object_cache_misses_total",
            MetricType::Counter,
            "Total local block cache misses for an object storage disk.",
        );
        for cache in &obj_caches {
            enc.sample_u64_labeled(
                "coordinatordb_object_cache_misses_total",
                &[("disk", cache.disk_name.as_str())],
                cache.misses,
            );
        }

        enc.begin_family(
            "coordinatordb_object_cache_evictions_total",
            MetricType::Counter,
            "Total local block cache evictions for an object storage disk.",
        );
        for cache in &obj_caches {
            enc.sample_u64_labeled(
                "coordinatordb_object_cache_evictions_total",
                &[("disk", cache.disk_name.as_str())],
                cache.evictions,
            );
        }

        enc.begin_family(
            "coordinatordb_object_cache_singleflight_dedups_total",
            MetricType::Counter,
            "Total concurrent remote fetches deduplicated by single-flight.",
        );
        for cache in &obj_caches {
            enc.sample_u64_labeled(
                "coordinatordb_object_cache_singleflight_dedups_total",
                &[("disk", cache.disk_name.as_str())],
                cache.single_flight_dedups,
            );
        }

        enc.begin_family(
            "coordinatordb_object_store_requests_total",
            MetricType::Counter,
            "Total remote object storage requests by disk and operation.",
        );
        for cache in &obj_caches {
            let disk = cache.disk_name.as_str();
            enc.sample_u64_labeled(
                "coordinatordb_object_store_requests_total",
                &[("disk", disk), ("op", "get")],
                cache.remote_get_requests,
            );
            enc.sample_u64_labeled(
                "coordinatordb_object_store_requests_total",
                &[("disk", disk), ("op", "put")],
                cache.remote_put_requests,
            );
            enc.sample_u64_labeled(
                "coordinatordb_object_store_requests_total",
                &[("disk", disk), ("op", "delete")],
                cache.remote_delete_requests,
            );
        }

        enc.begin_family(
            "coordinatordb_object_store_bytes_total",
            MetricType::Counter,
            "Total bytes transferred with remote object storage by disk and operation.",
        );
        for cache in &obj_caches {
            let disk = cache.disk_name.as_str();
            enc.sample_u64_labeled(
                "coordinatordb_object_store_bytes_total",
                &[("disk", disk), ("op", "get")],
                cache.remote_get_bytes,
            );
            enc.sample_u64_labeled(
                "coordinatordb_object_store_bytes_total",
                &[("disk", disk), ("op", "put")],
                cache.remote_put_bytes,
            );
        }
    }

    // 7. Storage summary, disks & optional per-table metrics.
    let include_tables = state.flags.include_tables();
    let storage = match state.context.storage_metrics(include_tables) {
        Ok(snapshot) => Some(snapshot),
        Err(error) => {
            PROMETHEUS_SERVER.warning(format_args!(
                "Failed to collect storage metrics snapshot: {}",
                OneLine(&error)
            ));
            None
        }
    };
    if let Some(storage) = &storage {
        enc.begin_family(
            "coordinatordb_databases",
            MetricType::Gauge,
            "Number of user databases in the catalog.",
        );
        enc.sample_u64("coordinatordb_databases", storage.databases);

        enc.begin_family(
            "coordinatordb_tables",
            MetricType::Gauge,
            "Number of user tables in the catalog.",
        );
        enc.sample_u64("coordinatordb_tables", storage.tables);

        enc.begin_family(
            "coordinatordb_parts_active",
            MetricType::Gauge,
            "Number of active data parts across all user tables.",
        );
        enc.sample_u64("coordinatordb_parts_active", storage.active_parts);

        enc.begin_family(
            "coordinatordb_parts_inactive",
            MetricType::Gauge,
            "Number of inactive data parts awaiting cleanup across all user tables.",
        );
        enc.sample_u64("coordinatordb_parts_inactive", storage.inactive_parts);

        enc.begin_family(
            "coordinatordb_storage_rows",
            MetricType::Gauge,
            "Total stored rows across all active user tables.",
        );
        enc.sample_u64("coordinatordb_storage_rows", storage.total_rows);

        enc.begin_family(
            "coordinatordb_storage_bytes",
            MetricType::Gauge,
            "Total bytes on disk across all active user tables.",
        );
        enc.sample_u64("coordinatordb_storage_bytes", storage.total_bytes);
    }

    let mut disks = Vec::new();
    for name in files.disk_names() {
        match files.disk_info(&name) {
            Ok(Some(info)) => disks.push(info),
            Ok(None) => {}
            Err(error) => {
                PROMETHEUS_SERVER.warning(format_args!(
                    "Failed to inspect disk '{name}' for metrics: {}",
                    OneLine(&error)
                ));
            }
        }
    }
    disks.sort_by(|a, b| a.name.cmp(&b.name));
    if !disks.is_empty() {
        enc.begin_family(
            "coordinatordb_disk_total_bytes",
            MetricType::Gauge,
            "Total capacity of a configured storage disk in bytes.",
        );
        for disk in &disks {
            enc.sample_u64_labeled(
                "coordinatordb_disk_total_bytes",
                &[
                    ("disk", disk.name.as_str()),
                    ("type", disk_type_label(disk.disk_type)),
                ],
                disk.total_space,
            );
        }

        enc.begin_family(
            "coordinatordb_disk_free_bytes",
            MetricType::Gauge,
            "Free space on a configured storage disk in bytes.",
        );
        for disk in &disks {
            enc.sample_u64_labeled(
                "coordinatordb_disk_free_bytes",
                &[
                    ("disk", disk.name.as_str()),
                    ("type", disk_type_label(disk.disk_type)),
                ],
                disk.free_space,
            );
        }

        enc.begin_family(
            "coordinatordb_disk_available",
            MetricType::Gauge,
            "Whether a configured storage disk is available and writable (1) or unavailable/read-only (0).",
        );
        for disk in &disks {
            let available = u64::from(!disk.has_failed && !disk.read_only);
            enc.sample_u64_labeled(
                "coordinatordb_disk_available",
                &[
                    ("disk", disk.name.as_str()),
                    ("type", disk_type_label(disk.disk_type)),
                ],
                available,
            );
        }

        enc.begin_family(
            "coordinatordb_disk_failed",
            MetricType::Gauge,
            "Whether a configured storage disk is currently marked failed (1) or healthy (0).",
        );
        for disk in &disks {
            enc.sample_u64_labeled(
                "coordinatordb_disk_failed",
                &[
                    ("disk", disk.name.as_str()),
                    ("type", disk_type_label(disk.disk_type)),
                ],
                u64::from(disk.has_failed),
            );
        }
    }

    if include_tables
        && let Some(storage) = &storage
        && !storage.per_table.is_empty()
    {
        enc.begin_family(
            "coordinatordb_table_parts_active",
            MetricType::Gauge,
            "Active data parts for a user table (emitted only when include_tables is true).",
        );
        for table in &storage.per_table {
            enc.sample_u64_labeled(
                "coordinatordb_table_parts_active",
                &[
                    ("database", table.database.as_str()),
                    ("table", table.table.as_str()),
                ],
                table.active_parts,
            );
        }

        enc.begin_family(
            "coordinatordb_table_rows",
            MetricType::Gauge,
            "Total stored rows for a user table (emitted only when include_tables is true).",
        );
        for table in &storage.per_table {
            enc.sample_u64_labeled(
                "coordinatordb_table_rows",
                &[
                    ("database", table.database.as_str()),
                    ("table", table.table.as_str()),
                ],
                table.rows,
            );
        }

        enc.begin_family(
            "coordinatordb_table_bytes",
            MetricType::Gauge,
            "Total bytes on disk for a user table (emitted only when include_tables is true).",
        );
        for table in &storage.per_table {
            enc.sample_u64_labeled(
                "coordinatordb_table_bytes",
                &[
                    ("database", table.database.as_str()),
                    ("table", table.table.as_str()),
                ],
                table.bytes,
            );
        }
    }

    // 8. Background maintenance pool.
    let maint = state.context.maintenance_metrics();
    enc.begin_family(
        "coordinatordb_maintenance_workers",
        MetricType::Gauge,
        "Configured worker threads in the background maintenance pool.",
    );
    enc.sample_u64("coordinatordb_maintenance_workers", maint.threads as u64);

    enc.begin_family(
        "coordinatordb_maintenance_tasks_active",
        MetricType::Gauge,
        "Background maintenance tasks currently executing.",
    );
    enc.sample_u64(
        "coordinatordb_maintenance_tasks_active",
        maint.active as u64,
    );

    enc.begin_family(
        "coordinatordb_maintenance_tasks_queued",
        MetricType::Gauge,
        "Background maintenance tasks queued for immediate or delayed execution.",
    );
    enc.sample_u64(
        "coordinatordb_maintenance_tasks_queued",
        maint.queued_now.saturating_add(maint.queued_delayed) as u64,
    );

    enc.begin_family(
        "coordinatordb_maintenance_tasks_completed_total",
        MetricType::Counter,
        "Total background maintenance tasks completed successfully.",
    );
    enc.sample_u64(
        "coordinatordb_maintenance_tasks_completed_total",
        maint.tasks_completed,
    );

    enc.begin_family(
        "coordinatordb_maintenance_tasks_failed_total",
        MetricType::Counter,
        "Total background maintenance tasks that failed.",
    );
    enc.sample_u64(
        "coordinatordb_maintenance_tasks_failed_total",
        maint.tasks_failed,
    );

    // 9. Async insert queue.
    let ai = state.context.async_insert_metrics();
    enc.begin_family(
        "coordinatordb_async_insert_enabled",
        MetricType::Gauge,
        "Whether asynchronous insert buffering is enabled (1) or disabled (0).",
    );
    enc.sample_u64("coordinatordb_async_insert_enabled", u64::from(ai.enabled));

    enc.begin_family(
        "coordinatordb_async_insert_active_buckets",
        MetricType::Gauge,
        "Number of active async insert buckets currently collecting, queued, or flushing.",
    );
    enc.sample_u64(
        "coordinatordb_async_insert_active_buckets",
        ai.active_buckets,
    );

    enc.begin_family(
        "coordinatordb_async_insert_queued_rows",
        MetricType::Gauge,
        "Number of rows currently buffered in the async insert queue.",
    );
    enc.sample_u64("coordinatordb_async_insert_queued_rows", ai.queued_rows);

    enc.begin_family(
        "coordinatordb_async_insert_queued_bytes",
        MetricType::Gauge,
        "Bytes currently buffered in the async insert queue.",
    );
    enc.sample_u64("coordinatordb_async_insert_queued_bytes", ai.queued_bytes);

    enc.begin_family(
        "coordinatordb_async_insert_memory_limit_bytes",
        MetricType::Gauge,
        "Configured memory limit for the async insert queue in bytes.",
    );
    enc.sample_u64(
        "coordinatordb_async_insert_memory_limit_bytes",
        ai.memory_limit_bytes,
    );

    enc.begin_family(
        "coordinatordb_async_insert_flushed_buckets_total",
        MetricType::Counter,
        "Total async insert buckets flushed by outcome.",
    );
    enc.sample_u64_labeled(
        "coordinatordb_async_insert_flushed_buckets_total",
        &[("status", "ok")],
        ai.flushed_buckets_ok,
    );
    enc.sample_u64_labeled(
        "coordinatordb_async_insert_flushed_buckets_total",
        &[("status", "failed")],
        ai.flushed_buckets_failed,
    );

    enc.begin_family(
        "coordinatordb_async_insert_flushed_rows_total",
        MetricType::Counter,
        "Total rows successfully flushed from the async insert queue.",
    );
    enc.sample_u64(
        "coordinatordb_async_insert_flushed_rows_total",
        ai.flushed_rows,
    );

    enc.begin_family(
        "coordinatordb_async_insert_flushed_bytes_total",
        MetricType::Counter,
        "Total bytes successfully flushed from the async insert queue.",
    );
    enc.sample_u64(
        "coordinatordb_async_insert_flushed_bytes_total",
        ai.flushed_bytes,
    );

    // 10. System log buffers.
    let logs = state.context.system_log_metrics();
    enc.begin_family(
        "coordinatordb_system_log_buffered_rows",
        MetricType::Gauge,
        "Rows currently buffered in memory awaiting flush to a system log table.",
    );
    enc.sample_u64_labeled(
        "coordinatordb_system_log_buffered_rows",
        &[("log", "query_log")],
        logs.query_log.buffered_rows,
    );
    enc.sample_u64_labeled(
        "coordinatordb_system_log_buffered_rows",
        &[("log", "client_history")],
        logs.client_history.buffered_rows,
    );

    enc.begin_family(
        "coordinatordb_system_log_dropped_rows_total",
        MetricType::Counter,
        "Total system log rows dropped due to buffer capacity limits.",
    );
    enc.sample_u64_labeled(
        "coordinatordb_system_log_dropped_rows_total",
        &[("log", "query_log")],
        logs.query_log.dropped_rows_total,
    );
    enc.sample_u64_labeled(
        "coordinatordb_system_log_dropped_rows_total",
        &[("log", "client_history")],
        logs.client_history.dropped_rows_total,
    );

    enc.begin_family(
        "coordinatordb_system_log_flushed_rows_total",
        MetricType::Counter,
        "Total system log rows flushed to storage.",
    );
    enc.sample_u64_labeled(
        "coordinatordb_system_log_flushed_rows_total",
        &[("log", "query_log")],
        logs.query_log.flushed_rows_total,
    );
    enc.sample_u64_labeled(
        "coordinatordb_system_log_flushed_rows_total",
        &[("log", "client_history")],
        logs.client_history.flushed_rows_total,
    );

    enc.begin_family(
        "coordinatordb_system_log_flush_errors_total",
        MetricType::Counter,
        "Total failed background flush attempts for system log tables.",
    );
    enc.sample_u64_labeled(
        "coordinatordb_system_log_flush_errors_total",
        &[("log", "query_log")],
        logs.query_log.flush_errors_total,
    );
    enc.sample_u64_labeled(
        "coordinatordb_system_log_flush_errors_total",
        &[("log", "client_history")],
        logs.client_history.flush_errors_total,
    );

    // 11. Mutations & materialized view refreshes.
    if let Some(storage) = &storage {
        enc.begin_family(
            "coordinatordb_mutations_active",
            MetricType::Gauge,
            "Number of unfinished table mutations across all user tables.",
        );
        enc.sample_u64("coordinatordb_mutations_active", storage.mutations_active);

        enc.begin_family(
            "coordinatordb_mutations_pending_parts",
            MetricType::Gauge,
            "Total data parts remaining to be processed by active mutations.",
        );
        enc.sample_u64(
            "coordinatordb_mutations_pending_parts",
            storage.mutations_pending_parts,
        );

        enc.begin_family(
            "coordinatordb_mutations_failed",
            MetricType::Gauge,
            "Number of unfinished mutations that have recorded at least one failure.",
        );
        enc.sample_u64("coordinatordb_mutations_failed", storage.mutations_failed);
    }

    let mv = state.context.mv_refresh_metrics();
    enc.begin_family(
        "coordinatordb_mv_refreshes_by_status",
        MetricType::Gauge,
        "Number of refreshable materialized views grouped by current refresh status.",
    );
    for (status, count) in [
        ("scheduled", mv.scheduled),
        ("running", mv.running),
        ("paused", mv.paused),
        ("failed", mv.failed),
        ("idle", mv.idle),
    ] {
        enc.sample_u64_labeled(
            "coordinatordb_mv_refreshes_by_status",
            &[("status", status)],
            count,
        );
    }

    enc.begin_family(
        "coordinatordb_mv_refreshes_total",
        MetricType::Counter,
        "Total completed refresh executions across all refreshable materialized views.",
    );
    enc.sample_u64("coordinatordb_mv_refreshes_total", mv.refreshes_total);

    enc.begin_family(
        "coordinatordb_mv_refresh_retries_total",
        MetricType::Counter,
        "Total refresh retry attempts across all refreshable materialized views.",
    );
    enc.sample_u64("coordinatordb_mv_refresh_retries_total", mv.retries_total);

    // 12. Local MVCC & distributed 2PC transactions.
    let tx = state.context.transaction_metrics();
    enc.begin_family(
        "coordinatordb_transactions_active",
        MetricType::Gauge,
        "Number of currently active local MVCC transactions.",
    );
    enc.sample_u64("coordinatordb_transactions_active", tx.active_local);

    enc.begin_family(
        "coordinatordb_transactions_oldest_age_seconds",
        MetricType::Gauge,
        "Age in seconds of the oldest active local MVCC transaction (0 when none are active).",
    );
    enc.sample_f64(
        "coordinatordb_transactions_oldest_age_seconds",
        tx.oldest_local_age_seconds,
    );

    enc.begin_family(
        "coordinatordb_distributed_transactions_active",
        MetricType::Gauge,
        "Number of currently active distributed 2PC transactions.",
    );
    enc.sample_u64(
        "coordinatordb_distributed_transactions_active",
        tx.active_distributed,
    );

    enc.begin_family(
        "coordinatordb_distributed_transactions_in_doubt",
        MetricType::Gauge,
        "Number of in-doubt prepared distributed transactions awaiting coordinator resolution.",
    );
    enc.sample_u64(
        "coordinatordb_distributed_transactions_in_doubt",
        tx.in_doubt_distributed,
    );

    // 13. Cluster, replication & Raft metastore (emitted only when live rows exist).
    let mut cluster = state.context.cluster_metrics();
    if !cluster.nodes.is_empty() {
        cluster.nodes.sort_by(|a, b| {
            (&a.shard_id, &a.node_id, &a.role).cmp(&(&b.shard_id, &b.node_id, &b.role))
        });

        enc.begin_family(
            "coordinatordb_cluster_node_alive",
            MetricType::Gauge,
            "Whether a cluster node is reported alive (1) or unreachable (0).",
        );
        for node in &cluster.nodes {
            enc.sample_u64_labeled(
                "coordinatordb_cluster_node_alive",
                &[
                    ("shard", node.shard_id.as_str()),
                    ("node", node.node_id.as_str()),
                    ("role", node.role.as_str()),
                ],
                u64::from(node.is_alive),
            );
        }

        enc.begin_family(
            "coordinatordb_cluster_node_readonly",
            MetricType::Gauge,
            "Whether a cluster node is currently in read-only mode (1) or writable (0).",
        );
        for node in &cluster.nodes {
            enc.sample_u64_labeled(
                "coordinatordb_cluster_node_readonly",
                &[
                    ("shard", node.shard_id.as_str()),
                    ("node", node.node_id.as_str()),
                    ("role", node.role.as_str()),
                ],
                u64::from(node.is_readonly),
            );
        }

        enc.begin_family(
            "coordinatordb_cluster_node_consecutive_failures",
            MetricType::Gauge,
            "Consecutive health-check failures observed for a cluster node.",
        );
        for node in &cluster.nodes {
            enc.sample_u64_labeled(
                "coordinatordb_cluster_node_consecutive_failures",
                &[
                    ("shard", node.shard_id.as_str()),
                    ("node", node.node_id.as_str()),
                    ("role", node.role.as_str()),
                ],
                u64::from(node.consecutive_failures),
            );
        }
    }

    if !cluster.replication.is_empty() {
        cluster.replication.sort_by(|a, b| {
            (&a.shard_id, &a.peer_id, &a.role).cmp(&(&b.shard_id, &b.peer_id, &b.role))
        });

        enc.begin_family(
            "coordinatordb_replication_lag_lsn",
            MetricType::Gauge,
            "Replication lag in LSN entries between head and applied LSN.",
        );
        for repl in &cluster.replication {
            enc.sample_u64_labeled(
                "coordinatordb_replication_lag_lsn",
                &[
                    ("shard", repl.shard_id.as_str()),
                    ("peer", repl.peer_id.as_str()),
                    ("role", repl.role.as_str()),
                ],
                repl.lag_lsn,
            );
        }

        enc.begin_family(
            "coordinatordb_replication_lag_seconds",
            MetricType::Gauge,
            "Replication lag in seconds for a shard peer.",
        );
        for repl in &cluster.replication {
            enc.sample_f64_labeled(
                "coordinatordb_replication_lag_seconds",
                &[
                    ("shard", repl.shard_id.as_str()),
                    ("peer", repl.peer_id.as_str()),
                    ("role", repl.role.as_str()),
                ],
                (repl.lag_ms as f64) / 1000.0,
            );
        }

        enc.begin_family(
            "coordinatordb_replication_paused",
            MetricType::Gauge,
            "Whether replication streaming is paused (1) or active (0).",
        );
        for repl in &cluster.replication {
            enc.sample_u64_labeled(
                "coordinatordb_replication_paused",
                &[
                    ("shard", repl.shard_id.as_str()),
                    ("peer", repl.peer_id.as_str()),
                    ("role", repl.role.as_str()),
                ],
                u64::from(repl.state.eq_ignore_ascii_case("paused")),
            );
        }

        enc.begin_family(
            "coordinatordb_replication_bytes_sent_total",
            MetricType::Counter,
            "Total replication bytes transmitted to a peer.",
        );
        for repl in &cluster.replication {
            enc.sample_u64_labeled(
                "coordinatordb_replication_bytes_sent_total",
                &[
                    ("shard", repl.shard_id.as_str()),
                    ("peer", repl.peer_id.as_str()),
                    ("role", repl.role.as_str()),
                ],
                repl.bytes_sent,
            );
        }
    }

    if !cluster.metastore.is_empty() {
        cluster.metastore.sort_by(|a, b| a.node_id.cmp(&b.node_id));

        enc.begin_family(
            "coordinatordb_metastore_is_leader",
            MetricType::Gauge,
            "Whether this Raft metastore node is the current leader (1) or not (0).",
        );
        for ms in &cluster.metastore {
            enc.sample_u64_labeled(
                "coordinatordb_metastore_is_leader",
                &[("node", ms.node_id.as_str())],
                u64::from(ms.role.eq_ignore_ascii_case("leader")),
            );
        }

        enc.begin_family(
            "coordinatordb_metastore_term",
            MetricType::Gauge,
            "Current Raft consensus term of the metastore node.",
        );
        for ms in &cluster.metastore {
            enc.sample_u64_labeled(
                "coordinatordb_metastore_term",
                &[("node", ms.node_id.as_str())],
                ms.current_term,
            );
        }

        enc.begin_family(
            "coordinatordb_metastore_commit_index",
            MetricType::Gauge,
            "Highest Raft log index known to be committed.",
        );
        for ms in &cluster.metastore {
            enc.sample_u64_labeled(
                "coordinatordb_metastore_commit_index",
                &[("node", ms.node_id.as_str())],
                ms.committed_index,
            );
        }

        enc.begin_family(
            "coordinatordb_metastore_last_log_index",
            MetricType::Gauge,
            "Last Raft log index written on the metastore node.",
        );
        for ms in &cluster.metastore {
            enc.sample_u64_labeled(
                "coordinatordb_metastore_last_log_index",
                &[("node", ms.node_id.as_str())],
                ms.last_log_index,
            );
        }

        enc.begin_family(
            "coordinatordb_metastore_catalog_version",
            MetricType::Gauge,
            "Applied and committed cluster catalog versions on the metastore node.",
        );
        for ms in &cluster.metastore {
            let node = ms.node_id.as_str();
            enc.sample_u64_labeled(
                "coordinatordb_metastore_catalog_version",
                &[("node", node), ("stage", "applied")],
                ms.applied_catalog_version,
            );
            enc.sample_u64_labeled(
                "coordinatordb_metastore_catalog_version",
                &[("node", node), ("stage", "committed")],
                ms.committed_catalog_version,
            );
        }

        enc.begin_family(
            "coordinatordb_metastore_quorum_healthy",
            MetricType::Gauge,
            "Whether the Raft metastore quorum is healthy (1) or degraded (0).",
        );
        for ms in &cluster.metastore {
            enc.sample_u64_labeled(
                "coordinatordb_metastore_quorum_healthy",
                &[("node", ms.node_id.as_str())],
                u64::from(ms.quorum_healthy),
            );
        }
    }

    enc.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator::QUERY_DURATION_BUCKETS_SEC;

    #[test]
    fn bucket_labels_match_engine_bucket_bounds() {
        assert_eq!(
            DURATION_BUCKET_LABELS.len(),
            QUERY_DURATION_BUCKETS_SEC.len()
        );
        for (label, &bound) in DURATION_BUCKET_LABELS
            .iter()
            .zip(QUERY_DURATION_BUCKETS_SEC.iter())
        {
            let parsed: f64 = label.parse().expect("bucket label must parse as f64");
            assert_eq!(parsed, bound, "mismatch for bucket label {label}");
        }
    }

    #[test]
    fn encoder_escapes_help_and_labels_and_formats_special_floats() {
        let mut enc = PrometheusEncoder::new();
        enc.begin_family(
            "coordinatordb_test_gauge",
            MetricType::Gauge,
            "Line one\\path\nLine two",
        );
        enc.sample_u64_labeled(
            "coordinatordb_test_gauge",
            &[("table", "a\"b\\c\nd"), ("db", "default")],
            42,
        );
        enc.begin_family("coordinatordb_test_floats", MetricType::Gauge, "Floats.");
        enc.sample_f64_labeled("coordinatordb_test_floats", &[("k", "nan")], f64::NAN);
        enc.sample_f64_labeled("coordinatordb_test_floats", &[("k", "pinf")], f64::INFINITY);
        enc.sample_f64_labeled(
            "coordinatordb_test_floats",
            &[("k", "ninf")],
            f64::NEG_INFINITY,
        );
        enc.sample_f64_labeled("coordinatordb_test_floats", &[("k", "ok")], 1.25);

        let text = enc.finish();
        assert_eq!(
            text,
            concat!(
                "# HELP coordinatordb_test_gauge Line one\\\\path\\nLine two\n",
                "# TYPE coordinatordb_test_gauge gauge\n",
                "coordinatordb_test_gauge{table=\"a\\\"b\\\\c\\nd\",db=\"default\"} 42\n",
                "# HELP coordinatordb_test_floats Floats.\n",
                "# TYPE coordinatordb_test_floats gauge\n",
                "coordinatordb_test_floats{k=\"nan\"} NaN\n",
                "coordinatordb_test_floats{k=\"pinf\"} +Inf\n",
                "coordinatordb_test_floats{k=\"ninf\"} -Inf\n",
                "coordinatordb_test_floats{k=\"ok\"} 1.25\n",
            )
        );
    }

    #[test]
    fn encoder_formats_monotonic_histogram_with_inf_sum_and_count() {
        let mut enc = PrometheusEncoder::new();
        enc.begin_family(
            "coordinatordb_query_duration_seconds",
            MetricType::Histogram,
            "Duration.",
        );
        let buckets = [1, 1, 2, 2, 2, 3, 3, 3, 3, 3, 3, 3, 3, 3];
        enc.histogram_series(
            "coordinatordb_query_duration_seconds",
            &[("kind", "select"), ("interface", "http")],
            &buckets,
            4,
            65.125,
        );
        let text = enc.finish();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(
            lines[0],
            "# HELP coordinatordb_query_duration_seconds Duration."
        );
        assert_eq!(
            lines[1],
            "# TYPE coordinatordb_query_duration_seconds histogram"
        );
        assert_eq!(
            lines[2],
            "coordinatordb_query_duration_seconds_bucket{kind=\"select\",interface=\"http\",le=\"0.001\"} 1"
        );
        assert_eq!(
            lines[15],
            "coordinatordb_query_duration_seconds_bucket{kind=\"select\",interface=\"http\",le=\"60\"} 3"
        );
        assert_eq!(
            lines[16],
            "coordinatordb_query_duration_seconds_bucket{kind=\"select\",interface=\"http\",le=\"+Inf\"} 4"
        );
        assert_eq!(
            lines[17],
            "coordinatordb_query_duration_seconds_sum{kind=\"select\",interface=\"http\"} 65.125"
        );
        assert_eq!(
            lines[18],
            "coordinatordb_query_duration_seconds_count{kind=\"select\",interface=\"http\"} 4"
        );
        assert_eq!(lines.len(), 19);
    }

    #[test]
    fn render_metrics_produces_valid_exposition_with_unique_headers() {
        let conn = coordinator::Connection::open_in_memory().unwrap();
        let context = Arc::new(conn.server_context().unwrap());
        context.enable_metrics();
        let workers = QueryWorkerPool::start(&context, 1).unwrap();
        let health = Arc::new(ServerHealth::new());
        health.mark_ready(None, None);
        let state = PrometheusState {
            context,
            access: AccessStore::new_in_memory(),
            health,
            metastore: None,
            nodes: None,
            connections: Connections::new(true),
            admission: Admission {
                connections: crate::server::Counter::new_connections(64),
                queries: crate::server::Counter::new_queries(16),
            },
            auth_counters: Arc::new(ServerAuthCounters::default()),
            workers,
            http_sessions: None,
            reload_metrics: Arc::new(ReloadMetrics::new()),
            live_tls: Arc::new(LiveTlsConfig::new(None)),
            path: "/metrics".to_owned(),
            flags: Arc::new(PrometheusLiveFlags::new(false, false)),
            start_time_seconds: 1_700_000_000.0,
        };
        let rendered = render_metrics(&state);
        assert!(rendered.ends_with('\n'));
        let mut seen_help = std::collections::HashSet::new();
        let mut seen_type = std::collections::HashSet::new();
        for line in rendered.lines() {
            if let Some(rest) = line.strip_prefix("# HELP ") {
                let name = rest.split_whitespace().next().unwrap();
                assert!(seen_help.insert(name), "duplicate # HELP for {name}");
            } else if let Some(rest) = line.strip_prefix("# TYPE ") {
                let mut parts = rest.split_whitespace();
                let name = parts.next().unwrap();
                let kind = parts.next().unwrap();
                assert!(
                    matches!(kind, "counter" | "gauge" | "histogram"),
                    "invalid type {kind} for {name}"
                );
                assert!(seen_type.insert(name), "duplicate # TYPE for {name}");
            } else {
                let mut parts = line.split_whitespace();
                let metric = parts.next().expect("sample metric name");
                let value = parts.next().expect("sample value");
                assert!(parts.next().is_none(), "unexpected trailing token: {line}");
                assert!(
                    matches!(value, "NaN" | "+Inf" | "-Inf") || value.parse::<f64>().is_ok(),
                    "invalid numeric value in line: {line}"
                );
                let base_name = metric.split('{').next().unwrap();
                let family = base_name
                    .strip_suffix("_bucket")
                    .or_else(|| base_name.strip_suffix("_sum"))
                    .or_else(|| base_name.strip_suffix("_count"))
                    .unwrap_or(base_name);
                assert!(
                    seen_type.contains(family),
                    "sample {metric} emitted without # TYPE for {family}"
                );
            }
        }
        assert_eq!(seen_help, seen_type);
        assert!(seen_type.contains("coordinatordb_build_info"));
        assert!(seen_type.contains("coordinatordb_server_ready"));
        assert!(seen_type.contains("coordinatordb_shutdown_handover_total"));
        assert!(seen_type.contains("coordinatordb_config_reloads_total"));
        assert!(seen_type.contains("coordinatordb_config_last_reload_success"));
        assert!(seen_type.contains("coordinatordb_config_last_reload_timestamp_seconds"));
        assert!(!seen_type.contains("coordinatordb_tls_certificate_not_after_timestamp_seconds"));
        assert!(seen_type.contains("coordinatordb_memory_tracked_bytes"));
        assert!(seen_type.contains("coordinatordb_query_errors_total"));
        assert!(seen_type.contains("coordinatordb_query_worker_panics_total"));
        assert!(seen_type.contains("coordinatordb_spill_bytes_total"));
        assert!(!seen_type.contains("coordinatordb_table_rows"));
    }
}
