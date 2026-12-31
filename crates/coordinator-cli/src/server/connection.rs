/*!
 * Per-connection async state machine, HELLO authentication, session state, and shard identity scoping.
 */

use super::admission::{Admission, Counter, Permit, ServerAuthCounters};
use super::dispatch::{DispatchOutcome, dispatch_native_request};
use super::refuse;
use crate::cluster_transport::verify_node_secret;
use crate::connections::{ConnectionGuard, Connections, client_info};
use crate::dtx_participant::ParticipantTxHub;
use crate::health::ServerHealth;
use crate::log::QueryId;
use crate::metastore::MetastoreHost;
use crate::playground::PlaygroundManager;
use crate::protocol::{
    ClientMetadata, HELLO_FLAG_LOCAL_ONLY, HELLO_FLAG_METASTORE, HELLO_FLAG_REPLICATION,
    MIN_PROTOCOL_VERSION, PROTOCOL_VERSION, Request, decode_request, hello_response_negotiated,
    negotiate_protocol, read_frame_with_limit_async, write_frame_with_limit_async,
};
use crate::replication::{ReplicationService, ReplicationSessionState};
use crate::runtime::QueryWorkerPool;
use crate::tls::AsyncServerStream;
use crate::{CliResult, VERSION};
use coordinator::{ClientInfo, Connection, Error, ErrorCode, ServerContext, WireCapabilities};
use coordinator_cluster::NodeCoordinator;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

/**
 * Serve one client until it disconnects: answer its hello on the client's own
 * connection (see [`greet`]), then read a request, run it, send the response.
 *
 * Every request gets a response: the result set or the engine error for SQL, the
 * candidates for a completion, or the error of a malformed request (see
 * `protocol::decode_request`).
 *
 * # Parameters
 *
 * * `peer` - the client's address, for the log.
 * * `database` - the server data directory; opening a connection shares its catalog
 *   and persistent table state with the other sessions.
 *
 * # Errors
 *
 * The errors that end the session, which the caller logs:
 *
 * * `IO_ERROR` - the socket fails, or the client closes it in the middle of a frame;
 * * `PROTOCOL_ERROR` `frame exceeds the configured limit` - the client announces an
 *   oversized frame.
 *
 * A clean disconnect is `Ok(())`, also before the hello, and so is a refused hello
 * (see [`greet`]), which is already logged.
 */
/** Explicit lifecycle states of one asynchronous native TCP/TLS client connection. */
enum NativeConnState {
    /** Performing async TCP/TLS handshake and verifying the connection admission permit. */
    Handshaking(tokio::net::TcpStream),
    /** Waiting for the client's opening `REQUEST_HELLO`, authenticating, and opening the session. */
    AwaitingHello {
        stream: crate::tls::AsyncServerStream,
        permit: Option<Permit>,
    },
    /** Authenticated and idle between requests (holds zero OS threads). */
    Idle {
        stream: crate::tls::AsyncServerStream,
        client: Box<ClientSession>,
        _permit: Permit,
    },
    /** Authenticated Raft metastore peer session served purely async on the Tokio reactor. */
    Metastore {
        stream: crate::tls::AsyncServerStream,
        host: Arc<MetastoreHost>,
    },
    /** Draining session-end cleanup (`repl_session`, `client_history` flush) before closing. */
    Closing {
        client: Option<Box<ClientSession>>,
        result: CliResult<()>,
    },
}

enum GreetOutcome {
    Sql(Box<ClientSession>),
    Metastore(Arc<MetastoreHost>),
}

/**
 * Serve one native TCP/TLS client asynchronously on the shared Tokio I/O runtime,
 * dispatching blocking SQL execution onto the shared [`QueryWorkerPool`].
 */
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_native_connection(
    stream: tokio::net::TcpStream,
    peer: String,
    database: Arc<Path>,
    context: Arc<ServerContext>,
    workers: Arc<QueryWorkerPool>,
    nodes: Option<Arc<NodeCoordinator>>,
    dtx_hub: Arc<ParticipantTxHub>,
    replication: Option<Arc<ReplicationService>>,
    metastore: Option<Arc<MetastoreHost>>,
    health: Arc<ServerHealth>,
    self_node_id: Arc<str>,
    self_secret_hash: Option<[u8; 32]>,
    max_message_size: usize,
    admission: Admission,
    auth_counters: Arc<ServerAuthCounters>,
    mut connection_permit: Option<Permit>,
    tls: Option<Arc<rustls::ServerConfig>>,
    connections: Arc<Connections>,
    access: Arc<coordinator::AccessStore>,
    playground: Arc<PlaygroundManager>,
    addresses: Option<(SocketAddr, SocketAddr)>,
    connected_time: u64,
) -> CliResult<()> {
    let mut state = NativeConnState::Handshaking(stream);

    loop {
        state = match state {
            NativeConnState::Handshaking(tcp) => {
                const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
                tcp.set_nodelay(true)?;
                let mut stream = match tokio::time::timeout(
                    HANDSHAKE_TIMEOUT,
                    crate::tls::accept_async(tcp, tls.clone()),
                )
                .await
                {
                    Ok(res) => res?,
                    Err(_) => {
                        return Err(Error::new(
                            ErrorCode::TimeoutExceeded,
                            "TLS handshake timed out",
                        ));
                    }
                };
                let permit = connection_permit.take();
                if permit.is_none() && metastore.is_none() {
                    admission.connections.record_rejection();
                    // Drain the client's HELLO frame before refusing and closing: closing a TCP
                    // socket while client bytes are still unread triggers RST on Linux, which can
                    // raise BrokenPipe/ConnectionReset before the client reads TOO_MANY_CONNECTIONS.
                    const REFUSAL_HELLO_TIMEOUT: Duration = Duration::from_secs(2);
                    const MAX_HELLO_FRAME: usize = 64 * 1024;
                    let _ = tokio::time::timeout(
                        REFUSAL_HELLO_TIMEOUT,
                        read_frame_with_limit_async(&mut stream, MAX_HELLO_FRAME),
                    )
                    .await;
                    let error = Error::new(
                        ErrorCode::TooManyConnections,
                        format!(
                            "Too many simultaneous connections. Maximum: {}",
                            admission.connections.limit()
                        ),
                    );
                    let payload = refuse(&peer, &error, max_message_size);
                    let _ = tokio::time::timeout(
                        HANDSHAKE_TIMEOUT,
                        write_frame_with_limit_async(&mut stream, &payload, max_message_size),
                    )
                    .await;
                    let _ = tokio::time::timeout(
                        HANDSHAKE_TIMEOUT,
                        tokio::io::AsyncWriteExt::shutdown(&mut stream),
                    )
                    .await;
                    return Ok(());
                }
                NativeConnState::AwaitingHello { stream, permit }
            }
            NativeConnState::AwaitingHello { mut stream, permit } => {
                let Some(outcome) = greet_async(
                    &mut stream,
                    &peer,
                    Arc::clone(&database),
                    Arc::clone(&context),
                    nodes.clone(),
                    Arc::clone(&dtx_hub),
                    replication.clone(),
                    metastore.clone(),
                    Arc::clone(&health),
                    Arc::clone(&self_node_id),
                    self_secret_hash,
                    max_message_size,
                    permit.is_some(),
                    &admission.connections,
                    &auth_counters,
                    Arc::clone(&connections),
                    Arc::clone(&access),
                    Arc::clone(&playground),
                    addresses,
                    connected_time,
                )
                .await?
                else {
                    return Ok(());
                };
                match outcome {
                    GreetOutcome::Sql(client) => NativeConnState::Idle {
                        stream,
                        client,
                        _permit: permit.unwrap_or_else(|| admission.connections.uncounted()),
                    },
                    GreetOutcome::Metastore(host) => {
                        // Release any client connection slot so Raft peers never consume SQL client capacity.
                        drop(permit);
                        NativeConnState::Metastore { stream, host }
                    }
                }
            }
            NativeConnState::Metastore { mut stream, host } => {
                match read_frame_with_limit_async(&mut stream, max_message_size).await {
                    Ok(Some(frame)) => {
                        let response = match decode_request(&frame) {
                            Ok(Request::MetastoreRpc { kind, payload }) => {
                                match host.handle_wire_rpc(kind, payload).await {
                                    Ok(bytes) => bytes,
                                    Err(err) => refuse(&peer, &err, max_message_size),
                                }
                            }
                            Ok(_) => refuse(
                                &peer,
                                &Error::new(
                                    ErrorCode::ProtocolError,
                                    "metastore session accepts only REQUEST_RAFT_* frames",
                                ),
                                max_message_size,
                            ),
                            Err(err) => refuse(&peer, &err, max_message_size),
                        };
                        const METASTORE_WRITE_TIMEOUT: Duration = Duration::from_secs(10);
                        match tokio::time::timeout(
                            METASTORE_WRITE_TIMEOUT,
                            write_frame_with_limit_async(&mut stream, &response, max_message_size),
                        )
                        .await
                        {
                            Ok(Ok(())) => NativeConnState::Metastore { stream, host },
                            Ok(Err(err)) => NativeConnState::Closing {
                                client: None,
                                result: Err(err.into()),
                            },
                            Err(_) => NativeConnState::Closing {
                                client: None,
                                result: Err(Error::new(
                                    ErrorCode::TimeoutExceeded,
                                    "metastore RPC response write timed out",
                                )),
                            },
                        }
                    }
                    Ok(None) => NativeConnState::Closing {
                        client: None,
                        result: Ok(()),
                    },
                    Err(err) => NativeConnState::Closing {
                        client: None,
                        result: Err(err.into()),
                    },
                }
            }
            NativeConnState::Idle {
                mut stream,
                client,
                _permit,
            } => match read_frame_with_limit_async(&mut stream, max_message_size).await {
                Ok(Some(request)) => {
                    match dispatch_native_request(
                        &mut stream,
                        &peer,
                        client,
                        request,
                        &workers,
                        max_message_size,
                        &admission,
                    )
                    .await
                    {
                        DispatchOutcome::Continue(client) => NativeConnState::Idle {
                            stream,
                            client,
                            _permit,
                        },
                        DispatchOutcome::Close { client, result } => {
                            NativeConnState::Closing { client, result }
                        }
                    }
                }
                Ok(None) => NativeConnState::Closing {
                    client: Some(client),
                    result: Ok(()),
                },
                Err(err) => NativeConnState::Closing {
                    client: Some(client),
                    result: Err(err.into()),
                },
            },
            NativeConnState::Closing { client, result } => {
                if let Some(mut client) = client {
                    let _ = tokio::task::spawn_blocking(move || {
                        if let Some(gtx_id) = client.db.active_dtx_id() {
                            client.db.abort_prepared_tx();
                            client.db.set_active_dtx_id(None);
                            if let Some(nodes) = client.nodes.as_ref() {
                                nodes.abort_distributed_tx(gtx_id);
                            }
                        }
                        client.repl_session.clear_all(&client.context);
                        if client.wrote_history {
                            let _ = client.db.flush_system_logs();
                        }
                        drop(client);
                    })
                    .await;
                }
                return result;
            }
        };
    }
}

/** One accepted SQL session and its introspection metadata (`Send` across the shared worker pool). */
pub(super) struct ClientSession {
    pub(super) db: Connection,
    pub(super) context: Arc<ServerContext>,
    pub(super) nodes: Option<Arc<NodeCoordinator>>,
    pub(super) dtx_hub: Arc<ParticipantTxHub>,
    pub(super) replication: Option<Arc<ReplicationService>>,
    pub(super) metastore: Option<Arc<MetastoreHost>>,
    pub(super) health: Arc<ServerHealth>,
    pub(super) access: Arc<coordinator::AccessStore>,
    pub(super) self_node_id: Arc<str>,
    #[allow(dead_code)]
    pub(super) negotiated_protocol: u32,
    #[allow(dead_code)]
    pub(super) negotiated_capabilities: WireCapabilities,
    pub(super) local_only: bool,
    pub(super) authenticated_as_node: bool,
    pub(super) is_replication: bool,
    pub(super) repl_session: ReplicationSessionState,
    pub(super) connection: Option<ConnectionGuard>,
    pub(super) process_client: ClientInfo,
    pub(super) user: String,
    pub(super) playground: Arc<PlaygroundManager>,
    /** Whether this session recorded any interactive history entries to flush on disconnect. */
    pub(super) wrote_history: bool,
}

impl ClientSession {
    /**
     * Whether this session is currently authorized to run inter-node cluster RPCs and apply
     * forwarded shard [`coordinator::ExecutionIdentity`] contexts.
     *
     * Requires a `HELLO_FLAG_LOCAL_ONLY` (or replication) handshake plus either a verified
     * `<self><secret>`, anonymous mode, or an active `ADMIN` account in the live [`AccessStore`].
     */
    pub(super) fn is_authorized_inter_node(&self) -> bool {
        is_authorized_inter_node(
            self.local_only,
            self.authenticated_as_node,
            &self.user,
            &self.access,
        )
    }
}

/**
 * Pure inter-node authorization check shared by [`ClientSession::is_authorized_inter_node`]
 * and unit tests.
 */
pub(super) fn is_authorized_inter_node(
    local_only: bool,
    authenticated_as_node: bool,
    user: &str,
    access: &coordinator::AccessStore,
) -> bool {
    local_only && (authenticated_as_node || access.is_anonymous_mode() || access.is_admin(user))
}

/** Original session access state restored when [`ScopedShardIdentity`] drops. */
enum ShardRestorePolicy {
    /** No identity switch was activated; leave the connection untouched on drop. */
    Unchanged,
    /** Restore unrestricted inter-node access (`NodeAllowAllAccess`) and prior session identity. */
    NodeAllowAll {
        user: String,
        active_roles: coordinator::ActiveRoleSet,
    },
    /** Restore the session's live [`coordinator::AccessStore`] policy and prior session identity. */
    SessionAccess {
        access: Arc<coordinator::AccessStore>,
        user: String,
        active_roles: coordinator::ActiveRoleSet,
    },
}

/**
 * RAII guard temporarily switching an authorized inter-node shard [`Connection`] to the
 * end-user's [`coordinator::ExecutionIdentity`] so `ROW POLICY`, RBAC, and `SETTINGS PROFILE`
 * rules apply identically across shards while avoiding duplicate quota and concurrency accounting.
 */
pub(super) struct ScopedShardIdentity<'a> {
    pub(super) db: &'a mut Connection,
    restore: ShardRestorePolicy,
}

impl<'a> ScopedShardIdentity<'a> {
    /**
     * Apply `identity` onto `db` when `allow_identity_switch` is true and `identity` names a
     * real end-user; returns an RAII guard that restores the connection's prior access policy,
     * username, and active role set on drop.
     *
     * Set `restore_node_allow_all` to `true` when `db`'s baseline policy is unrestricted
     * inter-node access (secret-authenticated node sessions and `ParticipantTxHub` connections),
     * or `false` when `db` belongs to an admin/anonymous inter-node session backed by `access`.
     */
    pub(super) fn enter(
        db: &'a mut Connection,
        identity: Option<&coordinator::ExecutionIdentity>,
        allow_identity_switch: bool,
        restore_node_allow_all: bool,
        access: &Arc<coordinator::AccessStore>,
        metastore: Option<&Arc<MetastoreHost>>,
    ) -> Self {
        if allow_identity_switch
            && let Some(id) = identity
            && !id.user.is_empty()
            && id.user != crate::cluster_transport::NODE_AUTH_USER
        {
            if access.sql_version() < id.access_version
                && let Some(host) = metastore
            {
                let _ = host.sync_access_now();
            }
            let prev_user = db.current_user().to_owned();
            let prev_roles = db.active_roles();
            let restore = if restore_node_allow_all {
                ShardRestorePolicy::NodeAllowAll {
                    user: prev_user,
                    active_roles: prev_roles,
                }
            } else {
                ShardRestorePolicy::SessionAccess {
                    access: Arc::clone(access),
                    user: prev_user,
                    active_roles: prev_roles,
                }
            };
            db.set_select_access(Arc::clone(access) as Arc<dyn coordinator::SelectAccess>);
            db.set_user(&id.user);
            db.set_active_roles(id.active_roles.clone());
            db.set_skip_quota_and_concurrency(true);
            return Self { db, restore };
        }
        Self {
            db,
            restore: ShardRestorePolicy::Unchanged,
        }
    }
}

impl Drop for ScopedShardIdentity<'_> {
    fn drop(&mut self) {
        match &self.restore {
            ShardRestorePolicy::Unchanged => {}
            ShardRestorePolicy::NodeAllowAll { user, active_roles } => {
                self.db.set_skip_quota_and_concurrency(false);
                self.db.set_select_access(Arc::new(NodeAllowAllAccess));
                self.db.set_user(user);
                self.db.set_active_roles(active_roles.clone());
            }
            ShardRestorePolicy::SessionAccess {
                access,
                user,
                active_roles,
            } => {
                self.db.set_skip_quota_and_concurrency(false);
                self.db
                    .set_select_access(Arc::clone(access) as Arc<dyn coordinator::SelectAccess>);
                self.db.set_user(user);
                self.db.set_active_roles(active_roles.clone());
            }
        }
    }
}

/** Clone `base` with `user` and `is_internal = false` when a shard identity is active. */
pub(super) fn process_client_for_identity(
    base: &ClientInfo,
    identity: Option<&coordinator::ExecutionIdentity>,
    allow_identity_switch: bool,
) -> ClientInfo {
    let mut out = base.clone();
    if allow_identity_switch
        && let Some(id) = identity
        && !id.user.is_empty()
        && id.user != crate::cluster_transport::NODE_AUTH_USER
    {
        out.user = id.user.clone();
        out.is_internal = false;
    }
    out
}

impl Drop for ClientSession {
    fn drop(&mut self) {
        if let Some(gtx_id) = self.db.active_dtx_id() {
            self.db.abort_prepared_tx();
            self.db.set_active_dtx_id(None);
            if let Some(nodes) = self.nodes.as_ref() {
                nodes.abort_distributed_tx(gtx_id);
            }
        }
    }
}

const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<ClientSession>();
};

/**
 * Answer the opening `REQUEST_HELLO` asynchronously, authenticating before opening the
 * session's [`Connection`] off the I/O reactor (`spawn_blocking` so handshakes cannot
 * block behind a saturated SQL [`QueryWorkerPool`]).
 */
/** Unrestricted access policy for authenticated inter-node cluster/replication sessions. */
pub(super) struct NodeAllowAllAccess;

impl coordinator::SelectAccess for NodeAllowAllAccess {
    fn table_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
        true
    }

    fn dictionary_allowed(&self, _user: &str, _database: &str, _object: &str) -> bool {
        true
    }

    fn statement_allowed(
        &self,
        _user: &str,
        _privilege: coordinator::Privilege,
        _database: &str,
        _object: &str,
    ) -> bool {
        true
    }

    fn is_unrestricted(&self) -> bool {
        true
    }
}

#[allow(clippy::too_many_arguments)]
async fn greet_async(
    stream: &mut AsyncServerStream,
    peer: &str,
    database: Arc<Path>,
    context: Arc<ServerContext>,
    nodes: Option<Arc<NodeCoordinator>>,
    dtx_hub: Arc<ParticipantTxHub>,
    replication: Option<Arc<ReplicationService>>,
    metastore: Option<Arc<MetastoreHost>>,
    health: Arc<ServerHealth>,
    self_node_id: Arc<str>,
    self_secret_hash: Option<[u8; 32]>,
    max_message_size: usize,
    has_connection_permit: bool,
    connection_counter: &Counter,
    auth_counters: &ServerAuthCounters,
    connections: Arc<Connections>,
    access: Arc<coordinator::AccessStore>,
    playground: Arc<PlaygroundManager>,
    addresses: Option<(SocketAddr, SocketAddr)>,
    connected_time: u64,
) -> CliResult<Option<GreetOutcome>> {
    const HELLO_TIMEOUT: Duration = Duration::from_secs(10);
    const MAX_HELLO_FRAME: usize = 64 * 1024;
    let frame_opt = match tokio::time::timeout(
        HELLO_TIMEOUT,
        read_frame_with_limit_async(stream, MAX_HELLO_FRAME),
    )
    .await
    {
        Ok(res) => res?,
        Err(_) => {
            return Err(Error::new(
                ErrorCode::TimeoutExceeded,
                "HELLO handshake timed out",
            ));
        }
    };
    let Some(request) = frame_opt else {
        return Ok(None);
    };
    let refusal = match decode_request(&request) {
        Ok(Request::Hello {
            protocol,
            min_protocol,
            capabilities,
            flags,
            client_version,
            client_name,
            os_user,
            client_hostname,
            client_agent,
            client_revision,
            user,
            password,
            database: current,
        }) => match negotiate_protocol(
            min_protocol,
            protocol,
            MIN_PROTOCOL_VERSION,
            PROTOCOL_VERSION,
        ) {
            None => Error::new(
                ErrorCode::IncompatibleProtocolVersion,
                format!(
                    "unsupported protocol version {protocol} (client min {min_protocol}; server supports {MIN_PROTOCOL_VERSION}..={PROTOCOL_VERSION})"
                ),
            ),
            Some(negotiated_protocol) => {
                let negotiated_capabilities = if negotiated_protocol >= 24 {
                    capabilities.intersect(WireCapabilities::CURRENT)
                } else {
                    WireCapabilities::default_for_protocol(negotiated_protocol)
                };
                let active_cluster_version =
                    metastore.as_ref().map(|host| host.active_cluster_version());
                let local_only = (flags & HELLO_FLAG_LOCAL_ONLY) != 0;
                let is_replication = (flags & HELLO_FLAG_REPLICATION) != 0;
                let is_metastore = (flags & HELLO_FLAG_METASTORE) != 0;
                let (authentication, authenticated_as_node) =
                    if (local_only || is_replication || is_metastore)
                        && let Some(expected_hash) = self_secret_hash
                    {
                        let result = if verify_node_secret(&expected_hash, password) {
                            Ok(())
                        } else {
                            auth_counters.record_node_failure();
                            Err(Error::new(ErrorCode::AccessDenied, "Invalid node secret"))
                        };
                        crate::audit::authentication(
                            "node",
                            user,
                            peer,
                            result.is_ok(),
                            result.as_ref().err().map(Error::error_code),
                        );
                        (result, true)
                    } else {
                        let access_for_auth = Arc::clone(&access);
                        let user_owned = user.to_owned();
                        let pass_owned = password.to_owned();
                        let mut result = tokio::task::spawn_blocking(move || {
                            access_for_auth.authenticate(&user_owned, &pass_owned)
                        })
                        .await
                        .unwrap_or_else(|_| Err(Error::internal("authentication task failed")));
                        if let Err(ref err) = result
                            && matches!(
                                err.error_code(),
                                ErrorCode::AuthenticationFailed | ErrorCode::AccountDisabled
                            )
                            && let Some(ref host) = metastore
                        {
                            let host_clone = Arc::clone(host);
                            let access_retry = Arc::clone(&access);
                            let user_retry = user.to_owned();
                            let pass_retry = password.to_owned();
                            result = tokio::task::spawn_blocking(move || {
                                let _ = host_clone.sync_access_now();
                                access_retry.authenticate(&user_retry, &pass_retry)
                            })
                            .await
                            .unwrap_or_else(|_| {
                                Err(Error::internal("authentication retry task failed"))
                            });
                        }
                        if result.is_err() {
                            auth_counters.record_native_failure();
                        }
                        crate::audit::authentication(
                            "native",
                            user,
                            peer,
                            result.is_ok(),
                            result.as_ref().err().map(Error::error_code),
                        );
                        (result, false)
                    };
                match authentication {
                    Err(error) => error,
                    Ok(()) => {
                        if (local_only || is_metastore || is_replication)
                            && !authenticated_as_node
                            && !access.is_anonymous_mode()
                            && !access.is_admin(user)
                        {
                            auth_counters.record_native_failure();
                            Error::new(
                                ErrorCode::AccessDenied,
                                "Inter-node session requires node secret or admin privilege",
                            )
                        } else if is_metastore {
                            if let Some(host) = metastore {
                                match tokio::time::timeout(
                                    HELLO_TIMEOUT,
                                    write_frame_with_limit_async(
                                        stream,
                                        &hello_response_negotiated(
                                            negotiated_protocol,
                                            negotiated_capabilities,
                                            active_cluster_version,
                                            VERSION,
                                            "default",
                                            max_message_size as u32,
                                        ),
                                        max_message_size,
                                    ),
                                )
                                .await
                                {
                                    Ok(res) => res?,
                                    Err(_) => {
                                        return Err(Error::new(
                                            ErrorCode::TimeoutExceeded,
                                            "metastore HELLO reply write timed out",
                                        ));
                                    }
                                }
                                return Ok(Some(GreetOutcome::Metastore(host)));
                            }
                            Error::new(
                                ErrorCode::UnsupportedFeature,
                                "embedded Raft metastore is not enabled on this server",
                            )
                        } else if !has_connection_permit && !authenticated_as_node {
                            connection_counter.record_rejection();
                            Error::new(
                                ErrorCode::TooManyConnections,
                                format!(
                                    "Too many simultaneous connections. Maximum: {}",
                                    connection_counter.limit()
                                ),
                            )
                        } else {
                            let current = if current.is_empty() {
                                "default".to_owned()
                            } else {
                                current.to_owned()
                            };
                            let open_ctx = Arc::clone(&context);
                            let open_access = Arc::clone(&access);
                            let open_db_path = Arc::clone(&database);
                            let current_for_open = current.clone();
                            let auth_user = user.to_owned();
                            let opened = tokio::task::spawn_blocking(
                                move || -> Result<Connection, Error> {
                                    let mut db = Connection::open_with_context(&open_ctx).map_err(
                                        |error| {
                                            error.with_context(format!(
                                                "cannot open {}",
                                                open_db_path.display()
                                            ))
                                        },
                                    )?;
                                    let policy: Arc<dyn coordinator::SelectAccess> =
                                        if authenticated_as_node {
                                            Arc::new(NodeAllowAllAccess)
                                        } else {
                                            open_access
                                        };
                                    db.reset_for_request(Some(&current_for_open), policy)?;
                                    db.set_user(&auth_user);
                                    Ok(db)
                                },
                            )
                            .await
                            .unwrap_or_else(|_| Err(Error::internal("session open task failed")));
                            match opened {
                                Ok(db) => {
                                    match tokio::time::timeout(
                                        HELLO_TIMEOUT,
                                        write_frame_with_limit_async(
                                            stream,
                                            &hello_response_negotiated(
                                                negotiated_protocol,
                                                negotiated_capabilities,
                                                active_cluster_version,
                                                VERSION,
                                                &current,
                                                max_message_size as u32,
                                            ),
                                            max_message_size,
                                        ),
                                    )
                                    .await
                                    {
                                        Ok(res) => res?,
                                        Err(_) => {
                                            return Err(Error::new(
                                                ErrorCode::TimeoutExceeded,
                                                "HELLO reply write timed out",
                                            ));
                                        }
                                    }
                                    let connection =
                                        addresses.and_then(|(peer_address, local_address)| {
                                            connections.register(
                                                peer_address,
                                                local_address,
                                                client_name,
                                                client_version,
                                                user,
                                                connected_time,
                                            )
                                        });
                                    let mut process_client = addresses
                                        .map(|(peer_address, local_address)| {
                                            client_info(
                                                peer_address,
                                                local_address,
                                                client_name,
                                                client_version,
                                                user,
                                                ClientMetadata {
                                                    os_user,
                                                    client_hostname,
                                                    client_agent,
                                                    client_revision,
                                                },
                                            )
                                        })
                                        .unwrap_or_default();
                                    process_client.connection_id =
                                        Some(connection.as_ref().map_or_else(
                                            || QueryId::random().bits(),
                                            ConnectionGuard::id,
                                        ));
                                    process_client.is_internal = local_only || is_replication;
                                    return Ok(Some(GreetOutcome::Sql(Box::new(ClientSession {
                                        db,
                                        context,
                                        nodes,
                                        dtx_hub,
                                        replication,
                                        metastore,
                                        health,
                                        access,
                                        self_node_id,
                                        negotiated_protocol,
                                        negotiated_capabilities,
                                        local_only: local_only || is_replication,
                                        authenticated_as_node,
                                        is_replication,
                                        repl_session: ReplicationSessionState::default(),
                                        connection,
                                        process_client,
                                        user: user.to_owned(),
                                        playground,
                                        wrote_history: false,
                                    }))));
                                }
                                Err(error) => error,
                            }
                        }
                    }
                }
            }
        },
        Ok(_) => Error::new(ErrorCode::ProtocolError, "expected a hello request"),
        Err(error) => error,
    };
    match tokio::time::timeout(
        HELLO_TIMEOUT,
        write_frame_with_limit_async(
            stream,
            &refuse(peer, &refusal, max_message_size),
            max_message_size,
        ),
    )
    .await
    {
        Ok(res) => res?,
        Err(_) => {
            return Err(Error::new(
                ErrorCode::TimeoutExceeded,
                "HELLO refusal write timed out",
            ));
        }
    }
    Ok(None)
}
