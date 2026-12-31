/*!
 * The server's independent HTTP listener and synchronous SQL exchange.
 *
 * Blocking engine work runs on a persistent pool of OS threads with one reusable SQL
 * session per worker. Each request resets that session over the shared server context.
 * Bounded channels carry request input
 * and encoded output, so neither a slow upload nor a slow download fills memory or blocks
 * the asynchronous runtime. Response headers wait for the first output chunk or clean EOF;
 * a later execution failure terminates the body without finalizing a partial document.
 * Playground uses separate native console processes on pseudo-terminals; its WebSocket
 * carries raw terminal bytes, while file uploads and downloads use bounded HTTP channels.
 */

use crate::CliResult;
use crate::cluster_transport::ConnectionLocalExecutor;
use crate::config::HttpSessionsConfig;
use crate::connections::{
    ConnectionGuard, Connections, QueryGuard, http_client_info, unix_seconds,
};
use crate::error_line::{KeepLines, OneLine};
use crate::health::ServerHealth;
use crate::http_session::{HttpSessionStore, SessionReservation, validate_session_id};
use crate::log::{Level, Logger, QueryId};
use crate::metastore::MetastoreHost;
use crate::playground::{
    ConsoleConnection, ConsoleCredentials, PlaygroundManager, SESSION_COOKIE, session_token,
};
use crate::runtime::QueryWorkerPool;
use crate::server::{
    Admission, EXECUTE_QUERY, InsertDecoder, Permit, ServerAuthCounters, append_insert_rows,
    flush_insert_rows,
};
use crate::summary::summary;
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, Extension, Path as UrlPath, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{delete, get, post};
use axum::serve::ListenerExt;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use coordinator::AccessStore;
use coordinator::{
    ClientInfo, Connection, Error, ErrorCode, ErrorQueryContext, QueryCancellation, QueryParams,
    ServerContext, Value,
};
use coordinator_cluster::{NodeCoordinator, StreamingInsertTarget, is_transport_error};
use coordinator_fileformat::options::FormatOptions;
use coordinator_output::{FnBatchSource, Format, OwnedBatch, Style, schema};
use coordinator_sql::{Setting, Statement, StatementPrefix, parse, parse_statement_prefix};
use futures_util::{StreamExt, stream};
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc as async_mpsc, oneshot};

/** The source of HTTP request errors outside SQL execution. */
const HTTP_HANDLER: Logger = Logger::new("HTTPHandler");
/** The source of HTTP listener state records. */
const HTTP_SERVER: Logger = Logger::new("HTTPServer");
/** Bytes per encoded channel message and output buffer. */
const HTTP_CHUNK_BYTES: usize = 64 * 1024;
/** Encoded chunks retained between the worker and a slow client. */
const OUTPUT_CHUNKS: usize = 2;
/** Input chunks retained between the HTTP body and an INSERT worker. */
const INPUT_CHUNKS: usize = 2;
/** Response header reporting whether a stateful HTTP session currently has an open transaction. */
const HEADER_IN_TRANSACTION: HeaderName = HeaderName::from_static("x-coordinatordb-in-transaction");

/** Data shared by the handlers of one HTTP listener. */
struct HttpState {
    context: Arc<ServerContext>,
    access: Arc<AccessStore>,
    metastore: Option<Arc<MetastoreHost>>,
    connections: Arc<Connections>,
    admission: Admission,
    auth_counters: Arc<ServerAuthCounters>,
    workers: Arc<QueryWorkerPool>,
    nodes: Option<Arc<NodeCoordinator>>,
    sessions: Arc<HttpSessionStore>,
    playground: Arc<PlaygroundManager>,
    local: SocketAddr,
}

/** Live HTTP request resources; dropping the last owner cancels its statement. */
struct RequestResources {
    _permit: Permit,
    connection: Option<ConnectionGuard>,
    cancellation: QueryCancellation,
}

impl Drop for RequestResources {
    fn drop(&mut self) {
        self.cancellation.cancel();
    }
}

/** Router-level state available immediately on listener bind, before storage recovery finishes. */
#[derive(Clone)]
struct HttpRouterState {
    health: Arc<ServerHealth>,
    ready: Arc<OnceLock<Arc<HttpState>>>,
}

/** Runs on the shared server Tokio runtime until shutdown; dropping stops the listener. */
pub(crate) struct HttpServer {
    local: SocketAddr,
    ready: Arc<OnceLock<Arc<HttpState>>>,
    shutdown: Option<oneshot::Sender<()>>,
    reaper_shutdown: Option<oneshot::Sender<()>>,
    sessions: Option<Arc<HttpSessionStore>>,
}

impl HttpServer {
    /**
     * Start the HTTP listener immediately on an already bound loopback socket so `/livez`,
     * `/readyz`, and `/ping` respond during storage recovery and cluster bootstrap.
     *
     * SQL and Playground routes return `503 Service Unavailable` until [`activate`](Self::activate)
     * installs the live engine state.
     *
     * # Errors
     *
     * Returns `IO_ERROR` if the nonblocking listener cannot be registered with Tokio.
     */
    pub(crate) fn start_listening(
        handle: &tokio::runtime::Handle,
        listener: TcpListener,
        health: Arc<ServerHealth>,
        playground_enabled: bool,
    ) -> CliResult<Self> {
        let local = listener.local_addr()?;
        listener.set_nonblocking(true)?;
        let _guard = handle.enter();
        let listener = tokio::net::TcpListener::from_std(listener)
            .map_err(|error| Error::from(error).with_context("cannot register HTTP listener"))?;
        let ready = Arc::new(OnceLock::new());
        let router_state = HttpRouterState {
            health,
            ready: Arc::clone(&ready),
        };
        let sql = Router::new().route("/", get(root).post(root));
        let playground = Router::new()
            .route("/play", get(playground))
            .route("/play/app.js", get(playground_javascript))
            .route("/play/style.css", get(playground_stylesheet))
            .route("/play/session", post(create_playground_session))
            .route("/play/session/{id}", delete(close_playground_session))
            .route(
                "/play/files",
                get(list_playground_files)
                    .post(upload_playground_file)
                    .delete(delete_all_playground_files),
            )
            .route("/play/files/content", get(download_playground_file));
        let protected = if playground_enabled {
            sql.merge(playground)
        } else {
            sql
        }
        .route_layer(middleware::from_fn_with_state(
            router_state.clone(),
            authenticate,
        ));
        let terminal = Router::new()
            .route("/play/session/{id}/terminal", get(playground_terminal))
            .route_layer(middleware::from_fn_with_state(
                router_state.clone(),
                authenticate_playground_terminal,
            ));
        let app = Router::new()
            .route("/ping", get(ping))
            .route("/livez", get(livez))
            .route("/readyz", get(readyz))
            .merge(protected);
        let app = if playground_enabled {
            app.merge(terminal)
        } else {
            app
        }
        .with_state(router_state)
        .layer(middleware::from_fn(cors));

        let (shutdown, stopped) = oneshot::channel();
        let task = handle.spawn(async move {
            let server = axum::serve(
                listener.tap_io(|stream| {
                    if let Err(error) = stream.set_nodelay(true) {
                        HTTP_SERVER.write(
                            Level::Warning,
                            None,
                            format_args!("Cannot set TCP_NODELAY: {error}"),
                        );
                    }
                }),
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async move {
                let _ = stopped.await;
            });
            if let Err(error) = server.await {
                HTTP_SERVER.error(format_args!("HTTP listener failed: {error}"));
            }
        });
        drop(task);
        Ok(Self {
            local,
            ready,
            shutdown: Some(shutdown),
            reaper_shutdown: None,
            sessions: None,
        })
    }

    /**
     * Activate SQL and Playground routes on a running [`HttpServer`] once database recovery,
     * query workers, and cluster services are initialized.
     */
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn activate(
        &mut self,
        handle: &tokio::runtime::Handle,
        context: Arc<ServerContext>,
        access: Arc<AccessStore>,
        metastore: Option<Arc<MetastoreHost>>,
        connections: Arc<Connections>,
        admission: Admission,
        auth_counters: Arc<ServerAuthCounters>,
        workers: Arc<QueryWorkerPool>,
        nodes: Option<Arc<NodeCoordinator>>,
        playground_sessions: Arc<PlaygroundManager>,
        sessions_config: HttpSessionsConfig,
    ) {
        let sessions = HttpSessionStore::new(Arc::clone(&context), nodes.clone(), sessions_config);
        let (reaper_shutdown, reaper_stopped) = oneshot::channel();
        sessions.start_reaper(handle, reaper_stopped);
        let state = Arc::new(HttpState {
            context,
            access,
            metastore,
            connections,
            admission,
            auth_counters,
            workers,
            nodes,
            sessions: Arc::clone(&sessions),
            playground: playground_sessions,
            local: self.local,
        });
        let _ = self.ready.set(state);
        self.reaper_shutdown = Some(reaper_shutdown);
        self.sessions = Some(sessions);
    }

    /** Shared stateful HTTP session store for observability counters once activated. */
    pub(crate) fn sessions(&self) -> Option<Arc<HttpSessionStore>> {
        self.sessions.as_ref().map(Arc::clone)
    }
}

impl Drop for HttpServer {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(reaper_shutdown) = self.reaper_shutdown.take() {
            let _ = reaper_shutdown.send(());
        }
    }
}

/** Public legacy health check (`200 Ok.` once ready, `503` while starting or draining). */
async fn ping(State(router): State<HttpRouterState>) -> Response {
    let report = router.health.ping_status();
    let status = if report.ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    probe_response(status, report.http_body())
}

/** Public liveness probe (`200 Ok.` whenever the HTTP listener and process are alive). */
async fn livez() -> Response {
    probe_response(StatusCode::OK, "Ok.\n")
}

/** Public readiness probe (`200 Ok.` when ready for traffic, `503` with reason otherwise). */
async fn readyz(State(router): State<HttpRouterState>) -> Response {
    let report = router.health.readiness();
    let status = if report.ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    probe_response(status, report.http_body())
}

/** Infallible plain-text non-cacheable probe response for `/livez`, `/readyz`, and `/ping`. */
fn probe_response(status: StatusCode, text: &str) -> Response {
    let mut response = Response::new(Body::from(text.to_owned()));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/** The self-contained Playground connected to the real console of this server. */
async fn playground() -> Response {
    playground_response(
        coordinator_playground::INDEX_HTML,
        "text/html; charset=utf-8",
        Some(
            "default-src 'none'; script-src 'self'; style-src 'self' 'unsafe-inline'; \
             connect-src 'self'; img-src 'self' data: blob:; font-src 'self' data:; \
             base-uri 'none'; form-action 'none'; frame-ancestors 'self'",
        ),
    )
}

/** The bundled browser script. */
async fn playground_javascript() -> Response {
    playground_response(
        coordinator_playground::JAVASCRIPT,
        "text/javascript; charset=utf-8",
        None,
    )
}

/** The bundled browser stylesheet. */
async fn playground_stylesheet() -> Response {
    playground_response(
        coordinator_playground::STYLESHEET,
        "text/css; charset=utf-8",
        None,
    )
}

/** Serve one immutable asset compiled into the executable. */
fn playground_response(
    content: impl Into<Body>,
    content_type: &'static str,
    csp: Option<&str>,
) -> Response {
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CACHE_CONTROL, "no-store")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff");
    if let Some(csp) = csp {
        builder = builder.header(header::CONTENT_SECURITY_POLICY, csp);
    }
    builder
        .body(content.into())
        .expect("static Playground response headers are valid")
}

/** Create the real client process and return its tab-scoped WebSocket address. */
async fn create_playground_session(
    Extension(state): Extension<Arc<HttpState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Extension(credentials): Extension<ConsoleCredentials>,
    headers: HeaderMap,
) -> Response {
    let existing = headers
        .get("x-coordinatordb-session")
        .and_then(|value| value.to_str().ok());
    let ticket = match existing.and_then(|id| state.playground.attach(id, &credentials.username)) {
        Some(ticket) => Ok(ticket),
        None => {
            let playground = Arc::clone(&state.playground);
            match tokio::task::spawn_blocking(move || playground.create(credentials)).await {
                Ok(result) => result,
                Err(error) => Err(Error::internal(format!(
                    "Playground session task failed: {error}"
                ))),
            }
        }
    };
    match ticket {
        Ok(ticket) => {
            let cookie = format!(
                "{SESSION_COOKIE}={}; HttpOnly; SameSite=Strict; Path=/play/session/{}",
                ticket.token, ticket.id
            );
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::CACHE_CONTROL, "no-store")
                .header(header::SET_COOKIE, cookie)
                .body(Body::from(format!("{{\"id\":\"{}\"}}", ticket.id)))
                .expect("generated Playground session headers are valid")
        }
        Err(error) => request_error(&peer, error),
    }
}

/** Close one console without deleting its imported files or tables. */
async fn close_playground_session(
    Extension(state): Extension<Arc<HttpState>>,
    UrlPath(id): UrlPath<String>,
    Extension(credentials): Extension<ConsoleCredentials>,
) -> Response {
    let playground = Arc::clone(&state.playground);
    let closed = tokio::task::spawn_blocking(move || playground.close(&id, &credentials.username))
        .await
        .unwrap_or(false);
    if closed {
        Response::new(Body::empty())
    } else {
        text_response(StatusCode::NOT_FOUND, "Playground session not found\n")
    }
}

/** Authenticate the WebSocket with the HttpOnly cookie issued after Basic authentication. */
async fn authenticate_playground_terminal(
    State(router): State<HttpRouterState>,
    UrlPath(id): UrlPath<String>,
    mut request: Request,
    next: Next,
) -> Response {
    let Some(state) = router.ready.get() else {
        return probe_response(StatusCode::SERVICE_UNAVAILABLE, "Server is starting\n");
    };
    let Some(token) = session_token(request.headers()).map(str::to_owned) else {
        state.auth_counters.record_http_failure();
        return text_response(StatusCode::UNAUTHORIZED, "Playground session required\n");
    };
    let Some(session) = state.playground.authorize(&id, &token) else {
        state.auth_counters.record_http_failure();
        return text_response(StatusCode::UNAUTHORIZED, "Playground session expired\n");
    };
    request
        .extensions_mut()
        .insert(ConsoleConnection::new(session));
    next.run(request).await
}

/** Maximum WebSocket frame/message sizes accepted on the Playground terminal socket. */
const MAX_TERMINAL_WS_MESSAGE_BYTES: usize = 1024 * 1024;
const MAX_TERMINAL_WS_FRAME_BYTES: usize = 256 * 1024;

/** Upgrade one authenticated browser tab to its real console's ordered byte stream. */
async fn playground_terminal(
    Extension(connection): Extension<ConsoleConnection>,
    upgrade: WebSocketUpgrade,
) -> Response {
    upgrade
        .max_message_size(MAX_TERMINAL_WS_MESSAGE_BYTES)
        .max_frame_size(MAX_TERMINAL_WS_FRAME_BYTES)
        .on_upgrade(move |socket| serve_playground_terminal(connection, socket))
}

async fn serve_playground_terminal(connection: ConsoleConnection, mut socket: WebSocket) {
    let (replay, mut output) = connection.subscribe();
    for chunk in replay.chunks(HTTP_CHUNK_BYTES) {
        if socket
            .send(Message::Binary(Bytes::copy_from_slice(chunk)))
            .await
            .is_err()
        {
            return;
        }
    }
    loop {
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(1)) => {
                if !connection.is_alive() { break; }
            }
            received = socket.recv() => {
                match received {
                    Some(Ok(Message::Binary(bytes))) => {
                        let console = connection.clone();
                        match tokio::task::spawn_blocking(move || console.input(&bytes)).await {
                            Ok(Ok(())) => {}
                            Ok(Err(_)) | Err(_) => break,
                        }
                    }
                    Some(Ok(Message::Text(text))) => {
                        let mut fields = text.split(':');
                        if matches!(fields.next(), Some("resize"))
                            && let (Some(columns), Some(rows), None) = (fields.next(), fields.next(), fields.next())
                            && let (Ok(columns), Ok(rows)) = (columns.parse(), rows.parse())
                            && connection.resize(columns, rows).is_err() { break; }
                    }
                    Some(Ok(Message::Ping(bytes))) => {
                        if socket.send(Message::Pong(bytes)).await.is_err() { break; }
                    }
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    _ => {}
                }
            }
            chunk = output.recv() => {
                match chunk {
                    Ok(chunk) => {
                        if socket.send(Message::Binary(chunk.into())).await.is_err() { break; }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) | Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }
}

/** List the authenticated user's uploaded files, never another user's namespace. */
async fn list_playground_files(
    Extension(state): Extension<Arc<HttpState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Extension(credentials): Extension<ConsoleCredentials>,
) -> Response {
    let playground = Arc::clone(&state.playground);
    let username = credentials.username.clone();
    match tokio::task::spawn_blocking(move || playground.files(&username)).await {
        Ok(Ok(files)) => {
            let entries = files
                .into_iter()
                .map(|file| {
                    format!(
                        "{{\"fileName\":{},\"size\":{}}}",
                        json_string(&file.file_name),
                        file.size
                    )
                })
                .collect::<Vec<_>>()
                .join(",");
            json_response(&format!("[{entries}]"))
        }
        Ok(Err(error)) => request_error(&peer, error),
        Err(_) => request_error(&peer, Error::internal("Playground file listing stopped")),
    }
}

/** Stream one upload to disk and return the native import command for this console. */
async fn upload_playground_file(
    Extension(state): Extension<Arc<HttpState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Extension(credentials): Extension<ConsoleCredentials>,
    request: Request,
) -> Response {
    let Some(name) = query_parameter(request.uri().query(), "name") else {
        return request_error(
            &peer,
            Error::new(ErrorCode::InvalidArgument, "Upload requires a file name"),
        );
    };
    let target = match state.playground.begin_upload(&credentials.username, &name) {
        Ok(target) => target,
        Err(error) => return request_error(&peer, error),
    };
    let temporary = target.temporary.clone();
    let max_file_size = target.max_file_size;
    let (input, received) = async_mpsc::channel(INPUT_CHUNKS);
    let writer =
        tokio::task::spawn_blocking(move || write_upload(&temporary, received, max_file_size));
    tokio::spawn(feed_input(request.into_body(), Vec::new(), input));
    match writer.await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => return request_error(&peer, error),
        Err(_) => return request_error(&peer, Error::internal("Playground upload writer stopped")),
    }
    let temporary = target.temporary.clone();
    let playground = Arc::clone(&state.playground);
    let upload_name = name.clone();
    let finished =
        tokio::task::spawn_blocking(move || playground.finish_upload(target, &upload_name)).await;
    match finished {
        Ok(Ok(file)) => {
            let command = format!("import {}", file.id);
            json_response(&format!(
                "{{\"id\":{},\"fileName\":{},\"tableName\":{},\"command\":{}}}",
                json_string(&file.id),
                json_string(&file.file_name),
                json_string(&file.table_base),
                json_string(&command),
            ))
        }
        Ok(Err(error)) => {
            let _ = std::fs::remove_file(temporary);
            request_error(&peer, error)
        }
        Err(_) => {
            let _ = std::fs::remove_file(temporary);
            request_error(&peer, Error::internal("Playground upload finalize stopped"))
        }
    }
}

/** Remove one named file, or all files when no name is supplied; tables are untouched. */
async fn delete_all_playground_files(
    Extension(state): Extension<Arc<HttpState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Extension(credentials): Extension<ConsoleCredentials>,
    request: Request,
) -> Response {
    let name = query_parameter(request.uri().query(), "name");
    let playground = Arc::clone(&state.playground);
    let username = credentials.username.clone();
    let result = tokio::task::spawn_blocking(move || match name {
        Some(name) => playground.delete_file(&username, &name),
        None => playground.delete_files(&username),
    })
    .await;
    match result {
        Ok(Ok(())) => Response::new(Body::empty()),
        Ok(Err(error)) => request_error(&peer, error),
        Err(_) => request_error(&peer, Error::internal("Playground file deletion stopped")),
    }
}

/** Stream a download through bounded chunks rather than materializing a large file. */
async fn download_playground_file(
    Extension(state): Extension<Arc<HttpState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Extension(credentials): Extension<ConsoleCredentials>,
    request: Request,
) -> Response {
    let Some(name) = query_parameter(request.uri().query(), "name") else {
        return request_error(
            &peer,
            Error::new(ErrorCode::InvalidArgument, "Download requires a file name"),
        );
    };
    let playground = Arc::clone(&state.playground);
    let username = credentials.username.clone();
    let opened = tokio::task::spawn_blocking(move || -> Result<(std::fs::File, u64), Error> {
        let path = playground.file(&username, &name)?;
        let file = std::fs::File::open(&path)?;
        let size = file.metadata()?.len();
        Ok((file, size))
    })
    .await;
    let (mut file, size) = match opened {
        Ok(Ok(pair)) => pair,
        Ok(Err(error)) => return request_error(&peer, error),
        Err(_) => {
            return request_error(&peer, Error::internal("Playground download open stopped"));
        }
    };
    let (sender, receiver) = async_mpsc::channel::<io::Result<Bytes>>(OUTPUT_CHUNKS);
    tokio::task::spawn_blocking(move || {
        let mut buffer = [0; HTTP_CHUNK_BYTES];
        loop {
            match file.read(&mut buffer) {
                Ok(0) => break,
                Ok(read) => {
                    if sender
                        .blocking_send(Ok(Bytes::copy_from_slice(&buffer[..read])))
                        .is_err()
                    {
                        break;
                    }
                }
                Err(error) => {
                    let _ = sender.blocking_send(Err(error));
                    break;
                }
            }
        }
    });
    let body = stream::unfold(receiver, |mut receiver| async move {
        receiver.recv().await.map(|chunk| (chunk, receiver))
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::CONTENT_LENGTH, size)
        .header(header::CACHE_CONTROL, "no-store")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .body(Body::from_stream(body))
        .expect("file download headers are valid")
}

/** Write an upload to its unique temporary file and enforce the one-file limit. */
fn write_upload(
    path: &std::path::Path,
    mut input: async_mpsc::Receiver<InputEvent>,
    max_file_size: u64,
) -> Result<(), Error> {
    let result = (|| {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)?;
        let mut size = 0u64;
        while let Some(event) = input.blocking_recv() {
            match event {
                InputEvent::Data(bytes) => {
                    size += bytes.len() as u64;
                    if size > max_file_size {
                        return Err(Error::new(
                            ErrorCode::RequestTooLarge,
                            format!("Playground file exceeds the {max_file_size}-byte limit"),
                        ));
                    }
                    file.write_all(&bytes)?;
                }
                InputEvent::End => {
                    file.flush()?;
                    return Ok(());
                }
                InputEvent::Failed(error) => return Err(error),
            }
        }
        Err(Error::new(
            ErrorCode::IoError,
            "Playground upload ended unexpectedly",
        ))
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(path);
    }
    result
}

fn query_parameter(query: Option<&str>, expected: &str) -> Option<String> {
    form_urlencoded::parse(query.unwrap_or("").as_bytes())
        .find_map(|(name, value)| (name == expected).then(|| value.into_owned()))
}

fn json_string(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len() + 2);
    escaped.push('"');
    for character in text.chars() {
        match character {
            '"' => escaped.push_str("\\\""),
            '\\' => escaped.push_str("\\\\"),
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            '\t' => escaped.push_str("\\t"),
            character if character < ' ' => {
                use std::fmt::Write as _;
                let _ = write!(escaped, "\\u{:04x}", character as u32);
            }
            character => escaped.push(character),
        }
    }
    escaped.push('"');
    escaped
}

/** SQL and its optional formatted INSERT payload. */
#[allow(clippy::large_enum_variant)]
enum RequestWork {
    Query {
        sql: String,
        prefix: Option<StatementPrefix>,
        read_only: bool,
    },
    Transaction {
        sql: String,
    },
    Insert {
        prefix: String,
        format: String,
    },
}

/** Successful execution and the actual MIME metadata selected by its SQL FORMAT. */
struct WorkerSuccess {
    rows: usize,
    content_type: &'static str,
    tail: Bytes,
}

impl WorkerSuccess {
    /** Deliver the encoder's last buffered bytes together with its completion.
     * Larger writes have already passed through the bounded output channel. */
    fn finish(rows: usize, content_type: &'static str, writer: io::BufWriter<ChannelSink>) -> Self {
        let (_, tail) = writer.into_parts();
        Self {
            rows,
            content_type,
            tail: tail.expect("successful HTTP encoder").into(),
        }
    }
}

/** The worker's response events, ordered exactly as the encoder produced them. */
enum OutputEvent {
    Started {
        content_type: &'static str,
        chunk: Bytes,
        in_transaction: Option<bool>,
    },
    Chunk(Bytes),
    Finished {
        content_type: &'static str,
        tail: Bytes,
        in_transaction: Option<bool>,
    },
    Failed {
        error: Error,
        in_transaction: Option<bool>,
    },
}

/** A worker channel and the acknowledgement that releases its process registration. */
struct WorkerHandle {
    events: async_mpsc::Receiver<OutputEvent>,
    completion: oneshot::Sender<()>,
}

/** Streaming body state; dropping it acknowledges completion and cancels unfinished work. */
struct ResponseStream {
    events: async_mpsc::Receiver<OutputEvent>,
    first: Option<Bytes>,
    done: bool,
    completion: Option<oneshot::Sender<()>>,
    _resources: Arc<RequestResources>,
}

impl Drop for ResponseStream {
    fn drop(&mut self) {
        if let Some(completion) = self.completion.take() {
            let _ = completion.send(());
        }
    }
}

/** Fixed response bodies use the same completion acknowledgement as streamed bodies. */
#[derive(Clone)]
struct ResponseCompletion {
    _state: Arc<ResponseCompletionState>,
}

struct ResponseCompletionState(std::sync::Mutex<Option<oneshot::Sender<()>>>);

impl Drop for ResponseCompletionState {
    fn drop(&mut self) {
        let completion = self
            .0
            .get_mut()
            .unwrap_or_else(|error| error.into_inner())
            .take();
        if let Some(completion) = completion {
            let _ = completion.send(());
        }
    }
}

fn completion_extension(completion: oneshot::Sender<()>) -> ResponseCompletion {
    ResponseCompletion {
        _state: Arc::new(ResponseCompletionState(std::sync::Mutex::new(Some(
            completion,
        )))),
    }
}

/** Parse and execute the root endpoint's single statement. */
async fn root(
    Extension(state): Extension<Arc<HttpState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Extension(resources): Extension<Arc<RequestResources>>,
    request: Request,
) -> Response {
    let client = request
        .extensions()
        .get::<ClientInfo>()
        .cloned()
        .unwrap_or_default();
    let method = request.method().clone();
    let raw_query = request.uri().query().map(str::to_owned);
    let parameters = match parameters(raw_query.as_deref()) {
        Ok(parameters) => parameters,
        Err(error) => {
            if let Some((sql, db_name)) = extract_error_query_hint(raw_query.as_deref(), &error) {
                state.context.record_query_log_error(
                    QueryId::random(),
                    &client,
                    db_name.as_deref().unwrap_or("default"),
                    &sql,
                    statement_kind_hint(&sql),
                    &error,
                );
            }
            return request_error(&peer, error);
        }
    };
    let read_only = method == Method::GET;
    let request_database = parameters.database.clone();
    let query_params = QueryParams::named(parameters.query_params);
    let query_settings = parameters.settings;
    let body = request.into_body();
    if parameters.session_close {
        if read_only {
            return request_error(
                &peer,
                Error::new(
                    ErrorCode::InvalidArgument,
                    "HTTP session_close requires POST",
                ),
            );
        }
        if let Err(error) = ensure_empty_body(body).await {
            return request_error(&peer, error);
        }
        let session_id = parameters
            .session_id
            .as_deref()
            .expect("session_close requires session_id");
        let to_drop = match state.sessions.close(session_id, &client.user) {
            Ok(to_drop) => to_drop,
            Err(error) => return request_error(&peer, error),
        };
        if !to_drop.is_empty() {
            let sessions = Arc::clone(&state.sessions);
            let _ =
                tokio::task::spawn_blocking(move || sessions.cleanup_connections(to_drop)).await;
        }
        return text_response(StatusCode::OK, "");
    }
    if read_only && parameters.query.is_none() {
        if parameters.session_id.is_some() {
            return request_error(
                &peer,
                Error::new(
                    ErrorCode::InvalidArgument,
                    "HTTP session_id requires a SQL query or session_close=1",
                ),
            );
        }
        if let Err(error) = ensure_empty_body(body).await {
            return request_error(&peer, error);
        }
        return text_response(StatusCode::OK, "Ok.\n");
    }

    let has_session = parameters.session_id.is_some();
    let error_database = parameters.database.as_deref().unwrap_or("default");
    let (work, inline, body) = if read_only {
        let sql = parameters.query.expect("GET query was checked");
        if let Err(error) = ensure_empty_body(body).await {
            return request_error(&peer, error);
        }
        let raw_sql = sql.clone();
        match parse_request_sql(sql, true, has_session) {
            Ok((work, inline)) => (work, inline, Body::empty()),
            Err(error) => {
                state.context.record_query_log_error(
                    QueryId::random(),
                    &client,
                    error_database,
                    &raw_sql,
                    statement_kind_hint(&raw_sql),
                    &error,
                );
                return request_error(&peer, error);
            }
        }
    } else if let Some(sql) = parameters.query {
        let raw_sql = sql.clone();
        match parse_request_sql(sql, false, has_session) {
            Ok((work @ (RequestWork::Query { .. } | RequestWork::Transaction { .. }), inline)) => {
                if let Err(error) = ensure_empty_body(body).await {
                    return request_error(&peer, error);
                }
                (work, inline, Body::empty())
            }
            Ok((work, inline)) => (work, inline, body),
            Err(error) => {
                state.context.record_query_log_error(
                    QueryId::random(),
                    &client,
                    error_database,
                    &raw_sql,
                    statement_kind_hint(&raw_sql),
                    &error,
                );
                return request_error(&peer, error);
            }
        }
    } else {
        let bytes = match collect_body(body).await {
            Ok(bytes) => bytes,
            Err(error) => return request_error(&peer, error),
        };
        let sql = match String::from_utf8(bytes) {
            Ok(sql) => sql,
            Err(_) => {
                let error = Error::new(ErrorCode::SyntaxError, "HTTP SQL body is not valid UTF-8");
                state.context.record_query_log_error(
                    QueryId::random(),
                    &client,
                    error_database,
                    "",
                    "Unknown",
                    &error,
                );
                return request_error(&peer, error);
            }
        };
        let raw_sql = sql.clone();
        match parse_request_sql(sql, false, has_session) {
            Ok((work, inline)) => (work, inline, Body::empty()),
            Err(error) => {
                state.context.record_query_log_error(
                    QueryId::random(),
                    &client,
                    error_database,
                    &raw_sql,
                    statement_kind_hint(&raw_sql),
                    &error,
                );
                return request_error(&peer, error);
            }
        }
    };

    let session_reservation = if let Some(session_id) = parameters.session_id.as_deref() {
        match state.sessions.reserve(
            session_id,
            &client.user,
            parameters.session_timeout,
            parameters.session_check,
        ) {
            Ok((reservation, expired)) => {
                if !expired.is_empty() {
                    let cleanup_store = Arc::clone(&state.sessions);
                    tokio::task::spawn_blocking(move || cleanup_store.cleanup_connections(expired));
                }
                Some(reservation)
            }
            Err(error) => return request_error(&peer, error),
        }
    } else {
        None
    };

    let permit = match state.admission.queries.acquire() {
        Some(permit) => permit,
        None => {
            if let Some(reservation) = session_reservation {
                state.sessions.release_unused(reservation);
            }
            let error = Error::new(
                ErrorCode::TooManyQueries,
                format!(
                    "Too many simultaneous queries. Maximum: {}",
                    state.admission.queries.limit()
                ),
            );
            let (logged, statement) = worker_log_fields(&work);
            state.context.record_query_log_error(
                QueryId::random(),
                &client,
                error_database,
                &logged,
                statement,
                &error,
            );
            return request_error(&peer, error);
        }
    };
    let id = QueryId::random();
    let activity = resources
        .connection
        .as_ref()
        .map(|connection| connection.start_query(id));
    let cancellation = resources.cancellation.clone();
    let (input, receiver) = if matches!(work, RequestWork::Insert { .. }) {
        let (sender, receiver) = async_mpsc::channel(INPUT_CHUNKS);
        (Some(sender), Some(receiver))
    } else {
        (None, None)
    };
    let worker = match spawn_worker(WorkerJob {
        state: Arc::clone(&state),
        peer,
        client,
        id,
        _activity: activity,
        _permit: permit,
        cancellation,
        database: request_database,
        query_params,
        settings: query_settings,
        work,
        session: session_reservation,
        input: receiver,
        output: None,
        finished: None,
    }) {
        Ok(worker) => worker,
        Err(error) => return request_error(&peer, error),
    };
    if let Some(input) = input {
        tokio::spawn(feed_input(body, inline, input));
    }
    streaming_response(worker, resources).await
}

/** URL parameters accepted by the SQL endpoint. */
#[derive(Debug, Default)]
struct Parameters {
    query: Option<String>,
    database: Option<String>,
    session_id: Option<String>,
    session_timeout: Option<u64>,
    session_check: bool,
    session_close: bool,
    query_params: std::collections::HashMap<String, Value>,
    settings: Vec<Setting>,
}

/** Parse an HTTP boolean query parameter (`1`, `0`, `true`, `false`). */
fn parse_http_bool(name: &str, value: &str) -> coordinator::Result<bool> {
    if value == "1" || value.eq_ignore_ascii_case("true") {
        Ok(true)
    } else if value == "0" || value.eq_ignore_ascii_case("false") {
        Ok(false)
    } else {
        Err(Error::new(
            ErrorCode::InvalidArgument,
            format!("HTTP parameter {name} must be 0, 1, true, or false, not \"{value}\""),
        ))
    }
}

/** Decode parameters (`query`, `database`, `session_*`, `param_<name>`, and query settings) and reject repeated or unsupported names. */
fn parameters(raw: Option<&str>) -> coordinator::Result<Parameters> {
    let mut parsed = Parameters::default();
    let mut seen_session_check = false;
    let mut seen_session_close = false;
    let mut seen_settings = std::collections::HashSet::new();
    for (name, value) in form_urlencoded::parse(raw.unwrap_or("").as_bytes()) {
        let name = name.into_owned();
        let value = value.into_owned();
        if let Some(param_name) = name.strip_prefix("param_") {
            if param_name.is_empty() {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    "HTTP parameter param_ requires a parameter name",
                ));
            }
            if parsed
                .query_params
                .insert(param_name.to_owned(), Value::string(value))
                .is_some()
            {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("HTTP parameter {name} is repeated"),
                ));
            }
            continue;
        }
        match name.as_str() {
            "query" => {
                if parsed.query.replace(value).is_some() {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        format!("HTTP parameter {name} is repeated"),
                    ));
                }
            }
            "database" => {
                if parsed.database.replace(value).is_some() {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        format!("HTTP parameter {name} is repeated"),
                    ));
                }
            }
            "session_id" => {
                validate_session_id(&value)?;
                if parsed.session_id.replace(value).is_some() {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        "HTTP parameter session_id is repeated",
                    ));
                }
            }
            "session_timeout" => {
                let seconds = value
                    .parse::<u64>()
                    .ok()
                    .filter(|s| *s > 0)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::InvalidArgument,
                            format!(
                                "HTTP parameter session_timeout must be a positive number of seconds, not \"{value}\""
                            ),
                        )
                    })?;
                if parsed.session_timeout.replace(seconds).is_some() {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        "HTTP parameter session_timeout is repeated",
                    ));
                }
            }
            "session_check" => {
                if seen_session_check {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        "HTTP parameter session_check is repeated",
                    ));
                }
                seen_session_check = true;
                parsed.session_check = parse_http_bool("session_check", &value)?;
            }
            "session_close" => {
                if seen_session_close {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        "HTTP parameter session_close is repeated",
                    ));
                }
                seen_session_close = true;
                parsed.session_close = parse_http_bool("session_close", &value)?;
            }
            _ if coordinator::is_query_setting(&name) => {
                if !seen_settings.insert(name.clone()) {
                    return Err(Error::new(
                        ErrorCode::InvalidArgument,
                        format!("HTTP parameter {name} is repeated"),
                    ));
                }
                parsed
                    .settings
                    .push(coordinator::parse_query_setting_http(&name, &value)?);
            }
            _ => {
                return Err(Error::new(
                    ErrorCode::InvalidArgument,
                    format!("Unknown HTTP parameter {name}"),
                ));
            }
        }
    }
    if parsed.session_id.is_none()
        && (parsed.session_timeout.is_some() || seen_session_check || seen_session_close)
    {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "HTTP parameters session_timeout, session_check, and session_close require session_id",
        ));
    }
    if parsed.session_close
        && (parsed.query.is_some()
            || parsed.session_timeout.is_some()
            || seen_session_check
            || !parsed.query_params.is_empty()
            || !parsed.settings.is_empty())
    {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "HTTP session_close cannot be combined with query or other session parameters",
        ));
    }
    Ok(parsed)
}

/** Validate one statement and separate only POST's formatted INSERT payload. */
fn parse_request_sql(
    sql: String,
    read_only: bool,
    has_session: bool,
) -> coordinator::Result<(RequestWork, Vec<u8>)> {
    let Some(prefix) = parse_statement_prefix(&sql)? else {
        return Ok((
            RequestWork::Query {
                sql,
                prefix: None,
                read_only,
            },
            Vec::new(),
        ));
    };
    let StatementPrefix::Statement {
        statement,
        consumed,
        formatted_insert,
        ..
    } = &prefix
    else {
        return Ok((
            RequestWork::Query {
                sql,
                prefix: Some(prefix),
                read_only,
            },
            Vec::new(),
        ));
    };
    if !has_session
        && matches!(
            statement,
            Statement::Prepare { .. } | Statement::Execute { .. } | Statement::Deallocate { .. }
        )
    {
        return Err(Error::new(
            ErrorCode::UnsupportedFeature,
            "Stateless HTTP does not support PREPARE, EXECUTE, or DEALLOCATE; use session_id, URL query parameters (param_<name>=<value>), or the native TCP protocol.",
        ));
    }
    let trailing = parse(&sql[*consumed..])?;
    if !trailing.statements.is_empty() {
        if !read_only && matches!(statement, Statement::Begin { .. }) {
            if !has_session
                && trailing.statements.iter().any(|stmt| {
                    matches!(
                        stmt,
                        Statement::Prepare { .. }
                            | Statement::Execute { .. }
                            | Statement::Deallocate { .. }
                    )
                })
            {
                return Err(Error::new(
                    ErrorCode::UnsupportedFeature,
                    "Stateless HTTP does not support PREPARE, EXECUTE, or DEALLOCATE; use session_id, URL query parameters (param_<name>=<value>), or the native TCP protocol.",
                ));
            }
            return Ok((RequestWork::Transaction { sql }, Vec::new()));
        }
        return Err(Error::new(
            ErrorCode::SyntaxError,
            "Multi-statements are not allowed",
        ));
    }
    if !has_session && !read_only && matches!(statement, Statement::Begin { .. }) {
        return Err(Error::new(
            ErrorCode::InvalidTransactionState,
            "Stateless HTTP does not support open transactions across requests; pass session_id or send BEGIN; ...; COMMIT; in a single POST request.",
        ));
    }
    if !read_only && let Some(insert) = formatted_insert {
        return Ok((
            RequestWork::Insert {
                prefix: insert.prefix.clone(),
                format: insert.format.clone(),
            },
            insert.data.clone().into_bytes(),
        ));
    }
    Ok((
        RequestWork::Query {
            sql,
            prefix: Some(prefix),
            read_only,
        },
        Vec::new(),
    ))
}

/** Hard ceiling for buffered non-streaming HTTP `POST /` SQL bodies (256 MiB). */
const MAX_HTTP_SQL_BODY_BYTES: usize = 256 * 1024 * 1024;

/** Read a non-streaming SQL body with a hard upper cap to prevent unbounded OOM allocations. */
async fn collect_body(body: Body) -> coordinator::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut input = body.into_data_stream();
    while let Some(frame) = input.next().await {
        let frame = frame.map_err(body_error)?;
        if bytes.len().saturating_add(frame.len()) > MAX_HTTP_SQL_BODY_BYTES {
            return Err(Error::new(
                ErrorCode::RequestTooLarge,
                format!(
                    "HTTP SQL body exceeds the {} limit; pass the INSERT statement in ?query= to stream large payloads",
                    crate::protocol::message_size(MAX_HTTP_SQL_BODY_BYTES)
                ),
            ));
        }
        bytes.extend_from_slice(&frame);
    }
    Ok(bytes)
}

/** Reject a body that would otherwise be silently ignored. */
async fn ensure_empty_body(body: Body) -> coordinator::Result<()> {
    let mut input = body.into_data_stream();
    while let Some(frame) = input.next().await {
        if !frame.map_err(body_error)?.is_empty() {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "HTTP body is only accepted for POST SQL or formatted INSERT data",
            ));
        }
    }
    Ok(())
}

/** Preserve an HTTP body transport failure as a server I/O error. */
fn body_error(error: axum::Error) -> Error {
    Error::new(
        ErrorCode::IoError,
        format!("Failed to read HTTP request body: {error}"),
    )
}

/** Forward inline and streamed INSERT data through a bounded channel. */
async fn feed_input(body: Body, inline: Vec<u8>, input: async_mpsc::Sender<InputEvent>) {
    for chunk in inline.chunks(HTTP_CHUNK_BYTES) {
        if input
            .send(InputEvent::Data(Bytes::copy_from_slice(chunk)))
            .await
            .is_err()
        {
            return;
        }
    }
    let mut body = body.into_data_stream();
    while let Some(frame) = body.next().await {
        match frame {
            Ok(frame) => {
                for chunk in frame.chunks(HTTP_CHUNK_BYTES) {
                    if input
                        .send(InputEvent::Data(Bytes::copy_from_slice(chunk)))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            }
            Err(error) => {
                let _ = input.send(InputEvent::Failed(body_error(error))).await;
                return;
            }
        }
    }
    let _ = input.send(InputEvent::End).await;
}

/** One formatted INSERT input notification. */
enum InputEvent {
    Data(Bytes),
    End,
    Failed(Error),
}

/** Everything owned by one blocking SQL worker for its complete response lifetime. */
struct WorkerJob {
    state: Arc<HttpState>,
    peer: SocketAddr,
    client: ClientInfo,
    id: QueryId,
    _activity: Option<QueryGuard>,
    _permit: Permit,
    cancellation: QueryCancellation,
    database: Option<String>,
    query_params: QueryParams,
    settings: Vec<Setting>,
    work: RequestWork,
    session: Option<SessionReservation>,
    input: Option<async_mpsc::Receiver<InputEvent>>,
    output: Option<async_mpsc::Sender<OutputEvent>>,
    finished: Option<oneshot::Receiver<()>>,
}

/** Queue blocking execution on the shared query worker pool using a stateless or stateful session. */
fn spawn_worker(mut job: WorkerJob) -> coordinator::Result<WorkerHandle> {
    let (output, events) = async_mpsc::channel(OUTPUT_CHUNKS);
    let (completion, finished) = oneshot::channel();
    job.output = Some(output.clone());
    job.finished = Some(finished);
    let workers = Arc::clone(&job.state.workers);
    if let Some(reservation) = job.session.take() {
        let sessions = Arc::clone(&job.state.sessions);
        // Wrap reservation so if enqueueing fails it is still released cleanly.
        let holder = std::sync::Arc::new(std::sync::Mutex::new(Some(reservation)));
        let holder_for_task = Arc::clone(&holder);
        if let Err(error) = workers.spawn_stateful(move || {
            let reservation = holder_for_task
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
                .expect("stateful HTTP session reservation is present");
            run_stateful_worker(job, reservation);
        }) {
            if let Some(reservation) = holder
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
            {
                sessions.release_unused(reservation);
            }
            return Err(error);
        }
    } else {
        workers.spawn_stateless(move |db| match db {
            Ok(db) => run_stateless_worker(job, db),
            Err(error) => {
                let _ = output.blocking_send(OutputEvent::Failed {
                    error,
                    in_transaction: None,
                });
            }
        })?;
    }
    Ok(WorkerHandle { events, completion })
}

/** Best-effort statement kind for pre-execution HTTP errors whose SQL already parsed cleanly. */
fn statement_kind_hint(sql: &str) -> &'static str {
    match parse_statement_prefix(sql) {
        Ok(Some(StatementPrefix::Statement { statement, .. })) => {
            coordinator_sql::query_kind(&statement)
        }
        _ => "Unknown",
    }
}

/**
 * Extract `(sql, database)` hints from raw HTTP URL query parameters when `parameters()`
 * rejects a request (for example, an invalid query setting value) so the failure is recorded
 * in `system.query_log` without polluting logs on non-SQL health checks.
 */
fn extract_error_query_hint(
    raw_query: Option<&str>,
    error: &Error,
) -> Option<(String, Option<String>)> {
    let raw = raw_query?;
    let mut query: Option<String> = None;
    let mut database: Option<String> = None;
    for (name, value) in form_urlencoded::parse(raw.as_bytes()) {
        if name == "query" && query.is_none() {
            query = Some(value.into_owned());
        } else if name == "database" && database.is_none() {
            database = Some(value.into_owned());
        }
    }
    if let Some(sql) = query {
        Some((sql, database))
    } else if error.error_code() == ErrorCode::InvalidSettingValue {
        Some((raw.to_owned(), database))
    } else {
        None
    }
}

/** Zero-copy handle to the raw SQL text of a [`RequestWork`], only formatted on errors. */
enum LoggedWorkSql {
    Sql(String),
    Insert { prefix: String, format: String },
}

impl LoggedWorkSql {
    fn from_ref(work: &RequestWork) -> Self {
        match work {
            RequestWork::Query { sql, .. } | RequestWork::Transaction { sql } => {
                Self::Sql(sql.clone())
            }
            RequestWork::Insert { prefix, format } => Self::Insert {
                prefix: prefix.clone(),
                format: format.clone(),
            },
        }
    }

    fn write_on_error(&self, id: QueryId, peer: &SocketAddr, error: &Error, elapsed: Duration) {
        if !EXECUTE_QUERY.is_enabled(Level::Error) {
            return;
        }
        match self {
            Self::Sql(sql) => {
                let logged = coordinator_sql::redact_sql_secrets(sql.trim_end());
                EXECUTE_QUERY.write(
                    Level::Error,
                    Some(&id),
                    format_args!(
                        "{} (from {peer}) (in query: {}) (elapsed: {:.3} sec)",
                        OneLine(error),
                        OneLine(logged.as_ref()),
                        elapsed.as_secs_f64()
                    ),
                );
            }
            Self::Insert { prefix, format } => {
                let logged = coordinator_sql::redact_sql_secrets(prefix);
                EXECUTE_QUERY.write(
                    Level::Error,
                    Some(&id),
                    format_args!(
                        "{} (from {peer}) (in query: {} FORMAT {}) (elapsed: {:.3} sec)",
                        OneLine(error),
                        OneLine(logged.as_ref()),
                        OneLine(format),
                        elapsed.as_secs_f64()
                    ),
                );
            }
        }
    }
}

/** Return the statement kind label for audit and query telemetry without allocating. */
fn worker_statement_kind(work: &RequestWork) -> &'static str {
    match work {
        RequestWork::Query {
            prefix: Some(coordinator_sql::StatementPrefix::Statement { statement, .. }),
            ..
        } => coordinator_sql::query_kind(statement),
        RequestWork::Query { sql, .. } => coordinator_sql::parse(sql)
            .ok()
            .and_then(|ast| ast.statements.first().map(coordinator_sql::query_kind))
            .unwrap_or("Unknown"),
        RequestWork::Transaction { .. } => "Begin",
        RequestWork::Insert { .. } => "Insert",
    }
}

/** Redacted SQL string for error-only `system.query_log` recording. */
fn worker_redacted_sql(work: &RequestWork) -> String {
    match work {
        RequestWork::Query { sql, .. } | RequestWork::Transaction { sql } => {
            coordinator_sql::redact_sql_secrets(sql.trim_end()).into_owned()
        }
        RequestWork::Insert { prefix, format } => {
            coordinator_sql::redact_sql_secrets(&format!("{prefix} FORMAT {format}")).into_owned()
        }
    }
}

/** Log the incoming HTTP SQL statement at `Debug` without allocating when `Debug` is disabled. */
fn log_worker_debug_start(work: &RequestWork, id: QueryId, peer: &SocketAddr) {
    if !EXECUTE_QUERY.is_enabled(Level::Debug) {
        return;
    }
    match work {
        RequestWork::Query { sql, .. } | RequestWork::Transaction { sql } => {
            let logged = coordinator_sql::redact_sql_secrets(sql.trim_end());
            EXECUTE_QUERY.write(
                Level::Debug,
                Some(&id),
                format_args!("(from {peer})\n{}", KeepLines(logged.as_ref())),
            );
        }
        RequestWork::Insert { prefix, format } => {
            let logged = coordinator_sql::redact_sql_secrets(prefix);
            EXECUTE_QUERY.write(
                Level::Debug,
                Some(&id),
                format_args!(
                    "(from {peer})\n{} FORMAT {format}",
                    KeepLines(logged.as_ref())
                ),
            );
        }
    }
}

/** Format SQL logging metadata for error-only rejection paths outside workers. */
fn worker_log_fields(work: &RequestWork) -> (String, &'static str) {
    (worker_redacted_sql(work), worker_statement_kind(work))
}

/** Execute and log one stateless request, resetting the worker's reusable session first. */
fn run_stateless_worker(job: WorkerJob, db: &mut Connection) {
    let WorkerJob {
        state,
        peer,
        client,
        id,
        _activity,
        _permit,
        cancellation,
        database,
        query_params,
        settings,
        work,
        session: _,
        input,
        output,
        finished,
    } = job;
    let output = output.expect("worker output is installed");
    let finished = finished.expect("worker completion is installed");
    let user = client.user.clone();
    let _query_context = ErrorQueryContext::enter(id.to_string());
    let statement = worker_statement_kind(&work);
    log_worker_debug_start(&work, id, &peer);
    let started = Instant::now();
    let access: Arc<dyn coordinator::SelectAccess> = state.access.clone();
    if let Err(error) = db.reset_for_request(database.as_deref(), access) {
        let logged = worker_redacted_sql(&work);
        state.context.record_query_log_error(
            id,
            &client,
            database.as_deref().unwrap_or("default"),
            &logged,
            statement,
            &error,
        );
        drop(_activity);
        drop(_permit);
        send_outcome(
            &output,
            id,
            &peer,
            &user,
            statement,
            &LoggedWorkSql::from_ref(&work),
            started,
            Err(error),
            None,
        );
        return;
    }
    db.begin_query(id, client, cancellation.clone());
    let nodes = state.nodes.as_deref();
    let (outcome, logged_sql) = match work {
        RequestWork::Query {
            sql,
            prefix,
            read_only,
        } => (
            execute_query(
                db,
                nodes,
                prefix,
                &settings,
                &query_params,
                read_only,
                false,
                &output,
            ),
            LoggedWorkSql::Sql(sql),
        ),
        RequestWork::Transaction { sql } => {
            let outcome =
                execute_transaction(db, nodes, &sql, &settings, &query_params, false, &output);
            (outcome, LoggedWorkSql::Sql(sql))
        }
        RequestWork::Insert { prefix, format } => {
            let outcome = execute_insert(
                db,
                nodes,
                &prefix,
                &format,
                &settings,
                input.expect("formatted INSERT has an input channel"),
                &cancellation,
            );
            (outcome, LoggedWorkSql::Insert { prefix, format })
        }
    };
    let outcome = match outcome {
        Err(error) if cancellation.is_cancelled() && error.error_code() == ErrorCode::IoError => {
            Err(cancelled_error())
        }
        outcome => outcome,
    };
    // Release the query state, activity handle, and admission permit before signalling EOF
    // so a client issuing the next request immediately upon receiving the HTTP response never
    // races with slot release.
    db.finish_query();
    drop(_activity);
    drop(_permit);
    drop(finished);
    send_outcome(
        &output,
        id,
        &peer,
        &user,
        statement,
        &logged_sql,
        started,
        outcome,
        None,
    );
}

/** Execute and log one stateful HTTP session request, returning the session before EOF. */
fn run_stateful_worker(job: WorkerJob, reservation: SessionReservation) {
    let WorkerJob {
        state,
        peer,
        client,
        id,
        _activity,
        _permit,
        cancellation,
        database,
        query_params,
        settings,
        work,
        session: _,
        input,
        output,
        finished,
    } = job;
    let output = output.expect("worker output is installed");
    let finished = finished.expect("worker completion is installed");
    let user = client.user.clone();
    let _query_context = ErrorQueryContext::enter(id.to_string());
    let statement = worker_statement_kind(&work);
    log_worker_debug_start(&work, id, &peer);
    let started = Instant::now();
    let access: Arc<dyn coordinator::SelectAccess> = state.access.clone();
    let mut session = match state
        .sessions
        .activate(reservation, &user, database.as_deref(), access)
    {
        Ok(session) => session,
        Err(error) => {
            let logged = worker_redacted_sql(&work);
            state.context.record_query_log_error(
                id,
                &client,
                database.as_deref().unwrap_or("default"),
                &logged,
                statement,
                &error,
            );
            drop(_activity);
            drop(_permit);
            drop(finished);
            send_outcome(
                &output,
                id,
                &peer,
                &user,
                statement,
                &LoggedWorkSql::from_ref(&work),
                started,
                Err(error),
                None,
            );
            return;
        }
    };
    session.begin_query(id, client, cancellation.clone());
    let nodes = state.nodes.as_deref();
    let (outcome, logged_sql) = match work {
        RequestWork::Query {
            sql,
            prefix,
            read_only,
        } => (
            execute_query(
                &mut session,
                nodes,
                prefix,
                &settings,
                &query_params,
                read_only,
                true,
                &output,
            ),
            LoggedWorkSql::Sql(sql),
        ),
        RequestWork::Transaction { sql } => {
            let outcome = execute_transaction(
                &mut session,
                nodes,
                &sql,
                &settings,
                &query_params,
                true,
                &output,
            );
            (outcome, LoggedWorkSql::Sql(sql))
        }
        RequestWork::Insert { prefix, format } => {
            let outcome = execute_insert(
                &mut session,
                nodes,
                &prefix,
                &format,
                &settings,
                input.expect("formatted INSERT has an input channel"),
                &cancellation,
            );
            (outcome, LoggedWorkSql::Insert { prefix, format })
        }
    };
    let outcome = match outcome {
        Err(error) if cancellation.is_cancelled() && error.error_code() == ErrorCode::IoError => {
            Err(cancelled_error())
        }
        outcome => outcome,
    };
    let in_transaction = session.in_transaction();
    session.finish_query();
    // Return the session to the idle pool before signalling EOF so a sequential client request
    // issued immediately upon reading the HTTP response never hits a spurious lock error.
    session.checkin();
    drop(_activity);
    drop(_permit);
    drop(finished);
    send_outcome(
        &output,
        id,
        &peer,
        &user,
        statement,
        &logged_sql,
        started,
        outcome,
        Some(in_transaction),
    );
}

/**
 * Resolve effective [`FormatOptions`] for a distributed query by layering HTTP
 * request settings and statement-level `SETTINGS` over defaults.
 *
 * # Errors
 *
 * Returns `INVALID_SETTING_VALUE` or `UNKNOWN_SETTING` if any setting is invalid.
 */
fn distributed_format_options(
    statement: &Statement,
    request_settings: &[Setting],
) -> coordinator::Result<FormatOptions> {
    let base =
        coordinator::format_options_with_settings(&FormatOptions::default(), request_settings)?;
    let stmt_settings: &[Setting] = match statement {
        Statement::Select(select) => &select.settings,
        Statement::Explain {
            statement: inner, ..
        } => match inner.as_ref() {
            Statement::Select(select) => &select.settings,
            _ => &[],
        },
        Statement::AlterTable(alter) => &alter.settings,
        Statement::Update(update) => &update.settings,
        Statement::Delete(delete) => &delete.settings,
        Statement::Merge(merge) => &merge.settings,
        Statement::Set(settings) => settings,
        _ => &[],
    };
    coordinator::format_options_with_settings(&base, stmt_settings)
}

/** Stream one query through the shared output renderer. */
#[allow(clippy::too_many_arguments)]
fn execute_query(
    db: &mut Connection,
    nodes: Option<&NodeCoordinator>,
    prefix: Option<StatementPrefix>,
    settings: &[Setting],
    query_params: &QueryParams,
    read_only: bool,
    has_session: bool,
    output: &async_mpsc::Sender<OutputEvent>,
) -> coordinator::Result<WorkerSuccess> {
    let in_tx_header = has_session.then(|| db.in_transaction());
    // Validate any explicit `FORMAT <name>` before starting execution so unknown formats
    // never start and cancel a `SelectStream` or run non-SELECT statements as `ok`.
    let resolved_format = if let Some(StatementPrefix::Statement {
        ref statement,
        ref source,
        output_format: Some(ref fmt),
        ..
    }) = prefix
    {
        match Format::resolve(fmt) {
            Ok(format) => Some(format),
            Err(error) => {
                db.record_query_log_error(
                    &format!("{source} FORMAT {fmt}"),
                    coordinator_sql::query_kind(statement),
                    &error,
                );
                return Err(error);
            }
        }
    } else {
        None
    };
    let mut query = if let Some(nodes) = nodes
        && let Some(StatementPrefix::Statement {
            ref statement,
            ref source,
            ..
        }) = prefix
    {
        let read_allowed = matches!(
            statement,
            Statement::Select(_)
                | Statement::ShowTables(_)
                | Statement::ShowDatabases(_)
                | Statement::ShowCreate(_)
                | Statement::ShowUsers
                | Statement::ShowRoles
                | Statement::ShowGrants { .. }
                | Statement::ShowRowPolicies { .. }
                | Statement::ShowCreateRowPolicy { .. }
                | Statement::ShowSettingsProfiles
                | Statement::ShowCreateSettingsProfile { .. }
                | Statement::ShowQuotas
                | Statement::ShowCreateQuota { .. }
                | Statement::ShowQuotaCurrent
                | Statement::Describe(_)
                | Statement::Exists(_)
        ) || matches!(
            statement,
            Statement::Explain { options, statement: inner }
                if !options.analyze || matches!(inner.as_ref(), Statement::Select(_))
        );
        let is_distributed = {
            let local_exec = ConnectionLocalExecutor::new(db);
            (!read_only || read_allowed) && !nodes.is_local_only_query(&local_exec, source)
        };
        if is_distributed {
            let is_dist_stream = {
                let local_exec = ConnectionLocalExecutor::new(db);
                nodes.is_distributed_stream_query(&local_exec, source, settings)
            };
            if is_dist_stream {
                if let Err(error) = nodes.ensure_catalog_caught_up() {
                    db.record_query_log_error(
                        source,
                        coordinator_sql::query_kind(statement),
                        &error,
                    );
                    return Err(error);
                }
                let current_db = db.current_database().to_owned();
                let identity = {
                    use coordinator_cluster::LocalExecutor as _;
                    let local_exec = ConnectionLocalExecutor::new(db);
                    local_exec.execution_identity()
                };
                let provider =
                    nodes.distributed_table_provider_with_identity(&current_db, settings, identity);
                db.query_stream_prefix_with_settings_and_params_and_distributed_provider(
                    prefix,
                    settings,
                    query_params,
                    read_only,
                    provider,
                )?
            } else {
                let started = Instant::now();
                let stmt_kind = coordinator_sql::query_kind(statement);
                let format = resolved_format.unwrap_or(Format::TSV);
                let gov = match db.begin_coordinator_governance(settings, Some(statement)) {
                    Ok(gov) => gov,
                    Err(error) => {
                        db.record_query_log_error(source, stmt_kind, &error);
                        return Err(error);
                    }
                };
                db.set_suppress_query_log(true);
                let dist_result = (|| -> coordinator::Result<(WorkerSuccess, u64)> {
                    let format_options = distributed_format_options(statement, settings)?;
                    let mut local_exec = ConnectionLocalExecutor::new(db);
                    let mut stream = if query_params.is_empty() {
                        nodes.execute_query_stream(&mut local_exec, source, settings)?
                    } else {
                        nodes.execute_query_stream_with_params(
                            &mut local_exec,
                            source,
                            query_params,
                            settings,
                        )?
                    };
                    let content_type = format.content_type_for(&format_options);
                    let columns = schema(stream.columns(), stream.types());
                    if format.name() == Format::JSON_LINES.name() {
                        let writer = coordinator_output::JsonLinesWriter::new(&columns);
                        let sink = ChannelSink::new(output.clone(), content_type, in_tx_header);
                        let mut out = io::BufWriter::with_capacity(HTTP_CHUNK_BYTES, sink);
                        let mut rows = 0usize;
                        let mut result_bytes = 0u64;
                        while let Some(block) = stream.next_block()? {
                            if block.rows() == 0 {
                                continue;
                            }
                            let next_rows = rows.saturating_add(block.rows());
                            gov.check_result_rows(next_rows as u64)?;
                            rows = next_rows;
                            result_bytes = result_bytes.saturating_add(block.estimated_bytes());
                            writer.write_block(&block, &mut out)?;
                        }
                        return Ok((WorkerSuccess::finish(rows, content_type, out), result_bytes));
                    }
                    let mut first_row = 0usize;
                    let mut result_bytes = 0u64;
                    let mut batch_source = FnBatchSource::new(columns, || {
                        while let Some(block) = stream.next_block()? {
                            if block.rows() == 0 {
                                continue;
                            }
                            let next_total = first_row.saturating_add(block.rows());
                            gov.check_result_rows(next_total as u64)?;
                            result_bytes = result_bytes.saturating_add(block.estimated_bytes());
                            let rows = block.to_rows()?;
                            let start = first_row;
                            first_row = next_total;
                            return Ok(Some(OwnedBatch {
                                first_row: start,
                                rows,
                            }));
                        }
                        Ok(None)
                    });
                    let sink = ChannelSink::new(output.clone(), content_type, in_tx_header);
                    let mut out = io::BufWriter::with_capacity(HTTP_CHUNK_BYTES, sink);
                    let rendered = coordinator_output::render(
                        &mut batch_source,
                        format,
                        Style::Plain,
                        &format_options,
                        &mut out,
                    )?;
                    Ok((
                        WorkerSuccess::finish(rendered.rows, content_type, out),
                        result_bytes,
                    ))
                })();
                db.set_suppress_query_log(false);
                match dist_result {
                    Ok((success, result_bytes)) => {
                        db.finish_coordinator_governance(gov, success.rows as u64, None);
                        db.record_external_query_log(
                            started.elapsed(),
                            source,
                            stmt_kind,
                            settings,
                            success.rows as u64,
                            result_bytes,
                            0,
                            Ok(()),
                        );
                        return Ok(success);
                    }
                    Err(error) => {
                        db.finish_coordinator_governance(gov, 0, Some(error.error_code()));
                        db.record_external_query_log(
                            started.elapsed(),
                            source,
                            stmt_kind,
                            settings,
                            0,
                            0,
                            0,
                            Err(&error),
                        );
                        return Err(error);
                    }
                }
            }
        } else {
            if (!read_only || read_allowed)
                && let Err(error) = nodes.ensure_catalog_caught_up()
            {
                db.record_query_log_error(source, coordinator_sql::query_kind(statement), &error);
                return Err(error);
            }
            db.query_stream_prefix_with_settings_and_params(
                prefix,
                settings,
                query_params,
                read_only,
            )?
        }
    } else {
        db.query_stream_prefix_with_settings_and_params(prefix, settings, query_params, read_only)?
    };
    let metadata = query.metadata().clone();
    let format = resolved_format.unwrap_or(Format::TSV);
    let content_type = format.content_type_for(&metadata.format_options);
    let columns = schema(&metadata.columns, &metadata.types);
    if format.name() == Format::JSON_LINES.name() {
        let writer = coordinator_output::JsonLinesWriter::new(&columns);
        let sink = ChannelSink::new(output.clone(), content_type, in_tx_header);
        let mut out = io::BufWriter::with_capacity(HTTP_CHUNK_BYTES, sink);
        let mut rows = 0;
        while let Some(batch) = query.next_block_batch()? {
            rows += batch.block.rows();
            writer.write_block(&batch.block, &mut out)?;
        }
        return Ok(WorkerSuccess::finish(rows, content_type, out));
    }
    let mut source = FnBatchSource::new(columns, || {
        query.next_batch().map(|batch| {
            batch.map(|batch| OwnedBatch {
                first_row: batch.first_row,
                rows: batch.rows,
            })
        })
    });
    let sink = ChannelSink::new(output.clone(), content_type, in_tx_header);
    let mut out = io::BufWriter::with_capacity(HTTP_CHUNK_BYTES, sink);
    let rendered = coordinator_output::render(
        &mut source,
        format,
        Style::Plain,
        &metadata.format_options,
        &mut out,
    )?;
    Ok(WorkerSuccess::finish(rendered.rows, content_type, out))
}

/** Execute a self-contained multi-statement transaction (`BEGIN; ...; COMMIT;`) in one HTTP POST. */
fn execute_transaction(
    db: &mut Connection,
    nodes: Option<&NodeCoordinator>,
    sql: &str,
    settings: &[Setting],
    query_params: &QueryParams,
    has_session: bool,
    output: &async_mpsc::Sender<OutputEvent>,
) -> coordinator::Result<WorkerSuccess> {
    let run_res = if let Some(nodes) = nodes {
        let is_distributed = {
            let local_exec = ConnectionLocalExecutor::new(db);
            !nodes.is_local_only_query(&local_exec, sql)
        };
        if is_distributed {
            let started = Instant::now();
            let parsed_stmt = coordinator_sql::parse(sql)
                .ok()
                .and_then(|mut ast| (ast.statements.len() == 1).then(|| ast.statements.remove(0)));
            let gov = match db.begin_coordinator_governance(settings, parsed_stmt.as_ref()) {
                Ok(gov) => gov,
                Err(error) => {
                    db.record_query_log_error(sql, "Begin", &error);
                    return Err(error);
                }
            };
            db.set_suppress_query_log(true);
            let mut res = {
                let mut local_exec = ConnectionLocalExecutor::new(db);
                if query_params.is_empty() {
                    nodes.execute_query(&mut local_exec, sql, settings)
                } else {
                    nodes.execute_query_with_params(&mut local_exec, sql, query_params, settings)
                }
            };
            db.set_suppress_query_log(false);
            if let Ok(ref qr) = res
                && let Err(err) = gov.check_result_rows(qr.rows.len() as u64)
            {
                res = Err(err);
            }
            let result_rows = res.as_ref().map_or(0, |qr| qr.rows.len() as u64);
            let err_code = res.as_ref().err().map(Error::error_code);
            db.finish_coordinator_governance(gov, result_rows, err_code);
            match &res {
                Ok(qr) => db.record_external_query_log(
                    started.elapsed(),
                    sql,
                    "Begin",
                    settings,
                    qr.rows.len() as u64,
                    0,
                    0,
                    Ok(()),
                ),
                Err(error) => db.record_external_query_log(
                    started.elapsed(),
                    sql,
                    "Begin",
                    settings,
                    0,
                    0,
                    0,
                    Err(error),
                ),
            }
            res
        } else if query_params.is_empty() {
            db.query_with_settings(sql, settings)
        } else {
            db.query_with_query_params(sql, query_params, settings)
        }
    } else if query_params.is_empty() {
        db.query_with_settings(sql, settings)
    } else {
        db.query_with_query_params(sql, query_params, settings)
    };

    let cleanup_uncommitted = |db: &mut Connection| {
        if let Some(gtx_id) = db.active_dtx_id() {
            db.abort_prepared_tx();
            db.set_active_dtx_id(None);
            if let Some(nodes) = nodes {
                nodes.abort_distributed_tx(gtx_id);
            }
        } else if db.in_transaction() {
            db.abort_prepared_tx();
        }
    };

    let result = match run_res {
        Ok(result) => result,
        Err(err) => {
            if !has_session {
                cleanup_uncommitted(db);
            }
            return Err(err);
        }
    };
    if !has_session && (db.active_dtx_id().is_some() || db.in_transaction()) {
        cleanup_uncommitted(db);
        let err = Error::new(
            ErrorCode::InvalidTransactionState,
            "Stateless HTTP transaction was not committed; rolled back automatically.",
        );
        db.record_query_log_error(sql, "Begin", &err);
        return Err(err);
    }
    let format = Format::TSV;
    let columns = schema(&result.columns, &result.types);
    let mut batch = Some(OwnedBatch {
        first_row: 0,
        rows: result.rows,
    });
    let mut batch_source = FnBatchSource::new(columns, || Ok(batch.take()));
    let sink = ChannelSink::new(
        output.clone(),
        format.content_type(),
        has_session.then(|| db.in_transaction()),
    );
    let mut out = io::BufWriter::with_capacity(HTTP_CHUNK_BYTES, sink);
    let rendered = coordinator_output::render(
        &mut batch_source,
        format,
        Style::Plain,
        &FormatOptions::default(),
        &mut out,
    )?;
    Ok(WorkerSuccess::finish(
        rendered.rows,
        format.content_type(),
        out,
    ))
}

/** Consume formatted input and publish it through the existing batch API. */
fn execute_insert(
    db: &mut Connection,
    nodes: Option<&NodeCoordinator>,
    prefix: &str,
    format: &str,
    settings: &[Setting],
    mut input: async_mpsc::Receiver<InputEvent>,
    cancellation: &QueryCancellation,
) -> coordinator::Result<WorkerSuccess> {
    let mut coord_gov: Option<coordinator::CoordinatorGovernance> = None;
    if let Some(nodes) = nodes {
        let insert_sql = format!("{prefix} FORMAT {format}");
        let gov = match db.begin_coordinator_governance(settings, None) {
            Ok(gov) => gov,
            Err(error) => {
                db.record_query_log_error(&insert_sql, "Insert", &error);
                return Err(error);
            }
        };
        let target = {
            let mut local_exec = ConnectionLocalExecutor::new(db);
            nodes.begin_streaming_insert(&mut local_exec, prefix, format, settings)
        };
        match target {
            Ok(StreamingInsertTarget::Remote { member, mut stream }) => {
                let started = Instant::now();
                let mut total_bytes = 0u64;
                let remote_res: coordinator::Result<()> = loop {
                    if cancellation.is_cancelled() {
                        break Err(cancelled_error());
                    }
                    match input.blocking_recv() {
                        Some(InputEvent::Data(data)) => {
                            total_bytes = total_bytes.saturating_add(data.len() as u64);
                            if let Err(err) = stream.send_chunk(&data) {
                                if is_transport_error(&err) {
                                    nodes.mark_remote_offline(&member, &err);
                                }
                                break Err(err);
                            }
                        }
                        Some(InputEvent::End) => {
                            break match stream.finish() {
                                Ok(()) => {
                                    nodes.note_remote_written_bytes(&member, total_bytes);
                                    Ok(())
                                }
                                Err(err) => {
                                    if is_transport_error(&err) {
                                        nodes.mark_remote_offline(&member, &err);
                                    }
                                    Err(err)
                                }
                            };
                        }
                        Some(InputEvent::Failed(error)) => break Err(error),
                        None => break Err(cancelled_error()),
                    }
                };
                match remote_res {
                    Ok(()) => {
                        db.finish_coordinator_governance(gov, 0, None);
                        db.record_external_query_log(
                            started.elapsed(),
                            &insert_sql,
                            "Insert",
                            settings,
                            0,
                            0,
                            total_bytes,
                            Ok(()),
                        );
                        return Ok(WorkerSuccess {
                            rows: 0,
                            content_type: Format::TSV.content_type(),
                            tail: Bytes::new(),
                        });
                    }
                    Err(err) => {
                        if let Some(gtx) = db.active_dtx_id() {
                            nodes.dtx_manager().mark_aborted(gtx);
                        }
                        db.finish_coordinator_governance(gov, 0, Some(err.error_code()));
                        db.record_external_query_log(
                            started.elapsed(),
                            &insert_sql,
                            "Insert",
                            settings,
                            0,
                            0,
                            total_bytes,
                            Err(&err),
                        );
                        return Err(err);
                    }
                }
            }
            Ok(StreamingInsertTarget::Local) => {
                coord_gov = Some(gov);
            }
            Err(error) => {
                if let Some(gtx) = db.active_dtx_id() {
                    nodes.dtx_manager().mark_aborted(gtx);
                }
                db.finish_coordinator_governance(gov, 0, Some(error.error_code()));
                db.record_query_log_error(&insert_sql, "Insert", &error);
                return Err(error);
            }
        }
    }
    let result = insert_inner(db, prefix, format, settings, &mut input, cancellation);
    match result {
        Ok(written_bytes) => {
            if let Some(gov) = coord_gov.take() {
                db.finish_coordinator_governance(gov, 0, None);
            }
            if let Some(nodes) = nodes {
                nodes.note_local_written_bytes(written_bytes);
            }
        }
        Err(error) => {
            db.abort_batch_with_error(prefix, format, &error);
            if let Some(nodes) = nodes
                && let Some(gtx) = db.active_dtx_id()
            {
                nodes.dtx_manager().mark_aborted(gtx);
            }
            if let Some(gov) = coord_gov.take() {
                db.finish_coordinator_governance(gov, 0, Some(error.error_code()));
            }
            return Err(error);
        }
    }
    Ok(WorkerSuccess {
        rows: 0,
        content_type: Format::TSV.content_type(),
        tail: Bytes::new(),
    })
}

/** The fallible INSERT loop, separated so every failure aborts unpublished state. */
fn insert_inner(
    db: &mut Connection,
    prefix: &str,
    format: &str,
    settings: &[Setting],
    input: &mut async_mpsc::Receiver<InputEvent>,
    cancellation: &QueryCancellation,
) -> coordinator::Result<u64> {
    let mut decoder = InsertDecoder::new(format)?;
    let initial = if decoder.is_binary() {
        db.query_batch_bytes_with_settings(prefix, format, &[], settings, false)
    } else {
        db.query_batch_raw_records_with_settings(prefix, format, &[], settings, false)
    };
    match initial {
        Err(error) if error.error_code() == ErrorCode::UnsupportedFeature => {}
        Err(error) => return Err(error),
        Ok(_) => {}
    }
    let mut rows = Vec::new();
    let mut batch_bytes = 0usize;
    let mut written_bytes = 0u64;
    loop {
        if cancellation.is_cancelled() {
            return Err(cancelled_error());
        }
        match input.blocking_recv() {
            Some(InputEvent::Data(data)) => {
                written_bytes = written_bytes.saturating_add(data.len() as u64);
                if decoder.is_binary() {
                    db.query_batch_bytes_with_settings(prefix, format, &data, settings, false)?;
                } else {
                    let decoded = decoder.push(&data)?;
                    append_insert_rows(
                        db,
                        prefix,
                        format,
                        settings,
                        &mut rows,
                        &mut batch_bytes,
                        decoded,
                    )?;
                }
            }
            Some(InputEvent::End) => {
                if decoder.is_binary() {
                    db.query_batch_bytes_with_settings(prefix, format, &[], settings, true)?;
                } else {
                    let decoded = decoder.finish()?;
                    append_insert_rows(
                        db,
                        prefix,
                        format,
                        settings,
                        &mut rows,
                        &mut batch_bytes,
                        decoded,
                    )?;
                    flush_insert_rows(db, prefix, format, settings, &mut rows, true)?;
                }
                return Ok(written_bytes);
            }
            Some(InputEvent::Failed(error)) => return Err(error),
            None => return Err(cancelled_error()),
        }
    }
}

/** Error shared by explicit cancellation and a disconnected request body. */
fn cancelled_error() -> Error {
    Error::new(ErrorCode::QueryWasCancelled, "Query was cancelled")
}

/** A bounded `Write` destination that marks the first encoded chunk. */
struct ChannelSink {
    output: async_mpsc::Sender<OutputEvent>,
    content_type: &'static str,
    in_transaction: Option<bool>,
    started: bool,
}

impl ChannelSink {
    fn new(
        output: async_mpsc::Sender<OutputEvent>,
        content_type: &'static str,
        in_transaction: Option<bool>,
    ) -> Self {
        Self {
            output,
            content_type,
            in_transaction,
            started: false,
        }
    }
}

impl Write for ChannelSink {
    fn write(&mut self, mut bytes: &[u8]) -> io::Result<usize> {
        let len = bytes.len();
        while !bytes.is_empty() {
            let size = bytes.len().min(HTTP_CHUNK_BYTES);
            let chunk = Bytes::copy_from_slice(&bytes[..size]);
            let event = if self.started {
                OutputEvent::Chunk(chunk)
            } else {
                self.started = true;
                OutputEvent::Started {
                    content_type: self.content_type,
                    chunk,
                    in_transaction: self.in_transaction,
                }
            };
            self.output
                .blocking_send(event)
                .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "HTTP response closed"))?;
            bytes = &bytes[size..];
        }
        Ok(len)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/** Log and send the terminal worker event without replacing its original error. */
#[allow(clippy::too_many_arguments)]
fn send_outcome(
    output: &async_mpsc::Sender<OutputEvent>,
    id: QueryId,
    peer: &SocketAddr,
    user: &str,
    statement: &str,
    logged: &LoggedWorkSql,
    started: Instant,
    outcome: coordinator::Result<WorkerSuccess>,
    in_transaction: Option<bool>,
) {
    let elapsed = started.elapsed();
    let (succeeded, error_code) = match &outcome {
        Ok(_) => (true, None),
        Err(error) => (false, Some(error.error_code())),
    };
    crate::audit::query(
        "http",
        user,
        &peer.to_string(),
        id,
        statement,
        succeeded,
        error_code,
        elapsed,
    );
    match outcome {
        Ok(success) => {
            if EXECUTE_QUERY.is_enabled(Level::Debug) {
                EXECUTE_QUERY.write(
                    Level::Debug,
                    Some(&id),
                    format_args!(
                        "Query finished: {} (from {peer})",
                        summary(success.rows, elapsed)
                    ),
                );
            }
            let _ = output.blocking_send(OutputEvent::Finished {
                content_type: success.content_type,
                tail: success.tail,
                in_transaction,
            });
        }
        Err(error) => {
            logged.write_on_error(id, peer, &error, elapsed);
            let _ = output.blocking_send(OutputEvent::Failed {
                error,
                in_transaction,
            });
        }
    }
}

/** Wait for early completion, then stream chunks until clean EOF or a late failure. */
async fn streaming_response(worker: WorkerHandle, resources: Arc<RequestResources>) -> Response {
    let WorkerHandle {
        mut events,
        completion,
    } = worker;
    let first = events.recv().await;
    let (status, content_type, first, done, in_transaction) = match first {
        Some(OutputEvent::Started {
            content_type,
            chunk,
            in_transaction,
        }) => (
            StatusCode::OK,
            content_type,
            Some(chunk),
            false,
            in_transaction,
        ),
        Some(OutputEvent::Finished {
            content_type,
            tail,
            in_transaction,
        }) => (
            StatusCode::OK,
            content_type,
            (!tail.is_empty()).then_some(tail),
            true,
            in_transaction,
        ),
        Some(OutputEvent::Failed {
            error,
            in_transaction,
        }) => {
            let mut response = query_error_response(error);
            if let Some(active) = in_transaction {
                response.headers_mut().insert(
                    HEADER_IN_TRANSACTION,
                    HeaderValue::from_static(if active { "1" } else { "0" }),
                );
            }
            response
                .extensions_mut()
                .insert(completion_extension(completion));
            return response;
        }
        Some(OutputEvent::Chunk(_)) => {
            let error = Error::internal("HTTP worker sent a chunk before starting the response");
            let mut response = query_error_response(error);
            response
                .extensions_mut()
                .insert(completion_extension(completion));
            return response;
        }
        None => {
            let mut response = query_error_response(Error::internal(
                "HTTP query worker ended without a response",
            ));
            response
                .extensions_mut()
                .insert(completion_extension(completion));
            return response;
        }
    };
    let length = done.then(|| first.as_ref().map_or(0, Bytes::len));
    let state = ResponseStream {
        events,
        first,
        done,
        completion: Some(completion),
        _resources: resources,
    };
    let body = stream::unfold(state, |mut state| async move {
        if let Some(first) = state.first.take() {
            return Some((Ok(first), state));
        }
        if state.done {
            return None;
        }
        let event = state.events.recv().await;
        match event {
            Some(OutputEvent::Chunk(chunk)) | Some(OutputEvent::Started { chunk, .. }) => {
                Some((Ok(chunk), state))
            }
            Some(OutputEvent::Finished { tail, .. }) => {
                state.done = true;
                (!tail.is_empty()).then_some((Ok(tail), state))
            }
            Some(OutputEvent::Failed { error, .. }) => {
                state.done = true;
                Some((Err(error), state))
            }
            None => {
                state.done = true;
                Some((
                    Err(Error::internal("HTTP response ended without completion")),
                    state,
                ))
            }
        }
    });
    let mut response = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    if let Some(length) = length {
        response = response.header(header::CONTENT_LENGTH, length);
    }
    if let Some(active) = in_transaction {
        response = response.header(
            HEADER_IN_TRANSACTION,
            HeaderValue::from_static(if active { "1" } else { "0" }),
        );
    }
    response
        .body(Body::from_stream(body))
        .expect("format metadata supplies valid response headers")
}

/**
 * Allow browser SQL requests from any origin without cookies.
 * Preflight bypasses authentication; actual requests keep the existing Basic policy.
 */
async fn cors(request: Request, next: Next) -> Response {
    if request.uri().path() != "/" {
        return next.run(request).await;
    }
    if request.method() == Method::OPTIONS {
        let mut response = Response::new(Body::empty());
        *response.status_mut() = StatusCode::NO_CONTENT;
        add_cors_headers(response.headers_mut());
        return response;
    }
    let mut response = next.run(request).await;
    add_cors_headers(response.headers_mut());
    response
}

fn add_cors_headers(headers: &mut HeaderMap) {
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("GET, POST, OPTIONS"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("Authorization, Content-Type"),
    );
    headers.insert(
        header::ACCESS_CONTROL_EXPOSE_HEADERS,
        HeaderValue::from_static("X-CoordinatorDB-In-Transaction"),
    );
}

/**
 * Verify Basic credentials and register request resources before calling the handler.
 * `/ping`, `/livez`, and `/readyz` bypass this middleware; with no configured users, the
 * identity is `default`.
 */
async fn authenticate(
    State(router): State<HttpRouterState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    mut request: Request,
    next: Next,
) -> Response {
    let Some(state) = router.ready.get() else {
        return probe_response(StatusCode::SERVICE_UNAVAILABLE, "Server is starting\n");
    };
    request.extensions_mut().insert(Arc::clone(state));
    let credentials = if state.access.is_anonymous_mode() {
        ConsoleCredentials {
            username: "default".to_owned(),
            password: String::new(),
        }
    } else {
        match authenticate_user_live(
            &state.access,
            state.metastore.as_ref(),
            request.headers(),
            &peer.to_string(),
            "http",
        )
        .await
        {
            Ok(credentials) => credentials,
            Err(error) => {
                state.auth_counters.record_http_failure();
                let status = error_status(&error);
                let challenge = status == StatusCode::UNAUTHORIZED;
                return error_response(&peer.to_string(), status, error, challenge);
            }
        }
    };
    let user = credentials.username.clone();
    let permit = if request.uri().path().starts_with("/play") {
        state.admission.connections.uncounted()
    } else {
        let Some(permit) = state.admission.connections.acquire() else {
            state.admission.connections.record_rejection();
            let error = Error::new(
                ErrorCode::TooManyConnections,
                format!(
                    "Too many simultaneous connections. Maximum: {}",
                    state.admission.connections.limit()
                ),
            );
            return error_response(
                &peer.to_string(),
                StatusCode::SERVICE_UNAVAILABLE,
                error,
                false,
            );
        };
        permit
    };
    let connection = state
        .connections
        .register_http(peer, state.local, &user, unix_seconds());
    let method = match *request.method() {
        Method::GET => 1,
        Method::POST => 2,
        _ => 0,
    };
    let user_agent = request
        .headers()
        .get(header::USER_AGENT)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let mut client = http_client_info(peer, state.local, &user, method, &user_agent);
    client.connection_id = Some(
        connection
            .as_ref()
            .map_or_else(|| QueryId::random().bits(), ConnectionGuard::id),
    );
    request.extensions_mut().insert(client);
    request.extensions_mut().insert(credentials);
    let resources = Arc::new(RequestResources {
        _permit: permit,
        connection,
        cancellation: QueryCancellation::default(),
    });
    request.extensions_mut().insert(Arc::clone(&resources));
    let mut response = next.run(request).await;
    response.extensions_mut().insert(resources);
    response
}

/**
 * Verify one Basic Authorization header against live [`AccessStore`], performing a one-shot
 * Raft metastore catch-up retry on auth/disabled rejection for read-your-writes across nodes.
 */
pub(crate) async fn authenticate_user_live(
    access: &Arc<AccessStore>,
    metastore: Option<&Arc<MetastoreHost>>,
    headers: &HeaderMap,
    peer: &str,
    interface: &str,
) -> Result<ConsoleCredentials, Error> {
    let (username, password) = decode_basic_header(headers)?;
    let access_clone = Arc::clone(access);
    let user_for_auth = username.clone();
    let pass_for_auth = password.clone();
    let mut authentication = tokio::task::spawn_blocking(move || {
        access_clone.authenticate(&user_for_auth, &pass_for_auth)
    })
    .await
    .unwrap_or_else(|_| Err(Error::internal("authentication task failed")));

    if let Err(ref err) = authentication
        && matches!(
            err.error_code(),
            ErrorCode::AuthenticationFailed | ErrorCode::AccountDisabled
        )
        && let Some(host) = metastore
    {
        let host_clone = Arc::clone(host);
        let access_retry = Arc::clone(access);
        let user_retry = username.clone();
        let pass_retry = password.clone();
        authentication = tokio::task::spawn_blocking(move || {
            let _ = host_clone.sync_access_now();
            access_retry.authenticate(&user_retry, &pass_retry)
        })
        .await
        .unwrap_or_else(|_| Err(Error::internal("authentication retry task failed")));
    }

    crate::audit::authentication(
        interface,
        &username,
        peer,
        authentication.is_ok(),
        authentication.as_ref().err().map(Error::error_code),
    );
    authentication?;
    Ok(ConsoleCredentials { username, password })
}

/** Decode an `Authorization: Basic ...` header without performing password verification. */
fn decode_basic_header(headers: &HeaderMap) -> Result<(String, String), Error> {
    let required = || {
        Error::new(
            ErrorCode::AuthenticationRequired,
            "HTTP access requires Basic authentication",
        )
    };
    let failed = || {
        Error::new(
            ErrorCode::AuthenticationFailed,
            "HTTP Basic authentication failed",
        )
    };
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let value = values.next().ok_or_else(required)?;
    if values.next().is_some() {
        return Err(failed());
    }
    let value = value.to_str().map_err(|_| required())?;
    let (scheme, encoded) = value.split_once(' ').ok_or_else(required)?;
    if !scheme.eq_ignore_ascii_case("basic") {
        return Err(required());
    }
    let decoded = BASE64.decode(encoded).map_err(|_| failed())?;
    let decoded = String::from_utf8(decoded).map_err(|_| failed())?;
    let (username, password) = decoded.split_once(':').ok_or_else(failed)?;
    Ok((username.to_owned(), password.to_owned()))
}

/** Map a known error cause to its early HTTP status without inspecting message text. */
fn error_status(error: &Error) -> StatusCode {
    match error.error_code() {
        ErrorCode::AuthenticationRequired | ErrorCode::AuthenticationFailed => {
            StatusCode::UNAUTHORIZED
        }
        ErrorCode::ReadOnly
        | ErrorCode::AccessDenied
        | ErrorCode::AccountDisabled
        | ErrorCode::RowPolicyViolation
        | ErrorCode::SettingConstraintViolation => StatusCode::FORBIDDEN,
        ErrorCode::QuotaExceeded | ErrorCode::TooManyConcurrentQueries => {
            StatusCode::TOO_MANY_REQUESTS
        }
        ErrorCode::RequestTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
        ErrorCode::TransactionConflict => StatusCode::CONFLICT,
        ErrorCode::TooManyConnections
        | ErrorCode::TooManyQueries
        | ErrorCode::AsyncInsertQueueFull
        | ErrorCode::SearchSnapshotExpired => StatusCode::SERVICE_UNAVAILABLE,
        ErrorCode::TimeoutExceeded | ErrorCode::AsyncInsertTimeout => StatusCode::GATEWAY_TIMEOUT,
        ErrorCode::IoError | ErrorCode::InternalError => StatusCode::INTERNAL_SERVER_ERROR,
        _ => StatusCode::BAD_REQUEST,
    }
}

/** Log a request-layer error and return its complete line. */
fn request_error(peer: &SocketAddr, error: Error) -> Response {
    let status = error_status(&error);
    error_response(&peer.to_string(), status, error, false)
}

/** Return an already logged SQL error without duplicate HTTPHandler logging. */
fn query_error_response(error: Error) -> Response {
    text_response(error_status(&error), &format!("{}\n", OneLine(&error)))
}

/** Return and log the complete error line without credentials or forwarding headers. */
fn error_response(peer: &str, status: StatusCode, error: Error, challenge: bool) -> Response {
    HTTP_HANDLER.error(format_args!("{} (from {peer})", OneLine(&error)));
    let mut response = text_response(status, &format!("{}\n", OneLine(&error)));
    if challenge {
        response.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            HeaderValue::from_static("Basic realm=\"CoordinatorDB\""),
        );
    }
    response
}

/** A generated JSON response without reflection of untrusted markup. */
fn json_response(text: &str) -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from(text.to_owned()))
        .expect("JSON response headers are valid")
}

/** A UTF-8 text response with no additional buffering. */
fn text_response(status: StatusCode, text: &str) -> Response {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(Body::from(text.to_owned()))
        .expect("static response headers are valid")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_parameters_accept_param_prefix_and_reject_duplicates_or_empty() {
        let parsed = parameters(Some(
            "database=analytics&query=SELECT+{x:Int64}&param_x=42&param_name=ada",
        ))
        .unwrap();
        assert_eq!(parsed.database.as_deref(), Some("analytics"));
        assert_eq!(parsed.query.as_deref(), Some("SELECT {x:Int64}"));
        assert_eq!(parsed.query_params.get("x"), Some(&Value::string("42")));
        assert_eq!(parsed.query_params.get("name"), Some(&Value::string("ada")));

        // Duplicate param_x is rejected.
        assert_eq!(
            parameters(Some("param_x=1&param_x=2"))
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidArgument
        );
        // Empty param_ name is rejected.
        assert_eq!(
            parameters(Some("param_=1")).unwrap_err().error_code(),
            ErrorCode::InvalidArgument
        );
        // Unknown parameter still rejected.
        assert_eq!(
            parameters(Some("unknown=1")).unwrap_err().error_code(),
            ErrorCode::InvalidArgument
        );
    }

    #[test]
    fn http_parameters_validate_session_options() {
        let parsed = parameters(Some(
            "database=analytics&session_id=tx-123_abc.4&session_timeout=30&session_check=1",
        ))
        .unwrap();
        assert_eq!(parsed.session_id.as_deref(), Some("tx-123_abc.4"));
        assert_eq!(parsed.session_timeout, Some(30));
        assert!(parsed.session_check);
        assert!(!parsed.session_close);

        let close = parameters(Some("session_id=tx-123&session_close=1")).unwrap();
        assert_eq!(close.session_id.as_deref(), Some("tx-123"));
        assert!(close.session_close);

        for invalid in [
            "session_id=",
            "session_id=bad%20space",
            "session_id=a/b",
            "session_timeout=60",
            "session_check=1",
            "session_close=1",
            "session_id=ok&session_timeout=0",
            "session_id=ok&session_timeout=abc",
            "session_id=ok&session_check=maybe",
            "session_id=ok&session_close=1&query=SELECT+1",
            "session_id=ok&session_close=1&session_check=1",
            "session_id=a&session_id=b",
        ] {
            assert_eq!(
                parameters(Some(invalid)).unwrap_err().error_code(),
                ErrorCode::InvalidArgument,
                "{invalid}"
            );
        }
    }

    #[test]
    fn stateless_http_rejects_prepare_execute_deallocate() {
        for sql in [
            "PREPARE q AS SELECT 1",
            "EXECUTE q(1)",
            "DEALLOCATE q",
            "DEALLOCATE ALL",
            "BEGIN; PREPARE q AS SELECT 1; EXECUTE q; COMMIT;",
        ] {
            let err = parse_request_sql(sql.to_owned(), false, false)
                .err()
                .expect("must reject stateful prepared statement over stateless HTTP");
            assert_eq!(err.error_code(), ErrorCode::UnsupportedFeature, "{sql}");
        }
    }

    #[test]
    fn stateful_http_allows_session_transactions_and_prepared_statements() {
        for sql in [
            "BEGIN",
            "BEGIN READ ONLY",
            "COMMIT",
            "ROLLBACK",
            "SAVEPOINT s1",
            "ROLLBACK TO SAVEPOINT s1",
            "RELEASE SAVEPOINT s1",
            "PREPARE q AS SELECT 1",
            "EXECUTE q",
            "DEALLOCATE q",
        ] {
            assert!(
                parse_request_sql(sql.to_owned(), false, true).is_ok(),
                "{sql}"
            );
        }
        assert_eq!(
            parse_request_sql("BEGIN".to_owned(), false, false)
                .err()
                .expect("stateless HTTP still rejects standalone BEGIN")
                .error_code(),
            ErrorCode::InvalidTransactionState
        );
    }

    #[test]
    fn http_parameters_parse_query_settings_and_map_async_insert_statuses() {
        let parsed = parameters(Some(
            "query=INSERT+INTO+t+FORMAT+json_lines&async_insert=1&wait_for_async_insert=0&async_insert_busy_timeout_ms=50",
        ))
        .unwrap();
        assert_eq!(parsed.settings.len(), 3);
        assert_eq!(parsed.settings[0].name, "async_insert");
        assert_eq!(parsed.settings[0].value, coordinator_sql::Literal::True);
        assert_eq!(parsed.settings[1].name, "wait_for_async_insert");
        assert_eq!(parsed.settings[1].value, coordinator_sql::Literal::False);
        assert_eq!(parsed.settings[2].name, "async_insert_busy_timeout_ms");

        // Duplicate query setting is rejected.
        assert_eq!(
            parameters(Some("async_insert=1&async_insert=0"))
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidArgument
        );
        // Invalid value for known query setting returns InvalidSettingValue (400).
        let err = parameters(Some("async_insert=maybe")).unwrap_err();
        assert_eq!(err.error_code(), ErrorCode::InvalidSettingValue);
        assert_eq!(error_status(&err), StatusCode::BAD_REQUEST);

        // Combining session_close with query settings is rejected.
        assert_eq!(
            parameters(Some("session_id=ok&session_close=1&async_insert=1"))
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidArgument
        );

        // HTTP status mappings for async insert errors.
        assert_eq!(
            error_status(&Error::new(ErrorCode::AsyncInsertQueueFull, "full")),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            error_status(&Error::new(ErrorCode::AsyncInsertTimeout, "timed out")),
            StatusCode::GATEWAY_TIMEOUT
        );
        assert_eq!(
            error_status(&Error::new(
                ErrorCode::SearchSnapshotExpired,
                "snapshot lease expired"
            )),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            error_status(&Error::new(
                ErrorCode::RowPolicyViolation,
                "row policy violated"
            )),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            error_status(&Error::new(
                ErrorCode::SettingConstraintViolation,
                "setting is readonly"
            )),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            error_status(&Error::new(ErrorCode::QuotaExceeded, "quota exceeded")),
            StatusCode::TOO_MANY_REQUESTS
        );
        assert_eq!(
            error_status(&Error::new(
                ErrorCode::TooManyConcurrentQueries,
                "too many concurrent queries"
            )),
            StatusCode::TOO_MANY_REQUESTS
        );

        // Distributed search and vector float query settings via HTTP query params.
        let search_parsed = parameters(Some(
            "query=SELECT+1&bm25_global_idf=1&distributed_search_two_phase=false&distributed_search_oversample=4&vector_search_index_fetch_multiplier=2.5",
        ))
        .unwrap();
        assert_eq!(search_parsed.settings.len(), 4);
        assert_eq!(search_parsed.settings[0].name, "bm25_global_idf");
        assert_eq!(
            search_parsed.settings[0].value,
            coordinator_sql::Literal::True
        );
        assert_eq!(
            search_parsed.settings[1].name,
            "distributed_search_two_phase"
        );
        assert_eq!(
            search_parsed.settings[1].value,
            coordinator_sql::Literal::False
        );
        assert_eq!(
            search_parsed.settings[2].name,
            "distributed_search_oversample"
        );
        assert_eq!(
            search_parsed.settings[3].name,
            "vector_search_index_fetch_multiplier"
        );
        assert_eq!(
            parameters(Some("distributed_search_oversample=99"))
                .unwrap_err()
                .error_code(),
            ErrorCode::InvalidSettingValue
        );
    }
}
