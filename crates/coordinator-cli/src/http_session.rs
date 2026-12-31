/*!
 * Stateful HTTP session storage, ownership enforcement, exclusive checkout,
 * and idle-timeout reaping with automatic transaction rollback.
 *
 * Each HTTP session owns an isolated [`coordinator::Connection`] created from the
 * shared [`ServerContext`]. Sessions preserve explicit transactions (`BEGIN` / `COMMIT`
 * / `ROLLBACK` / `SAVEPOINT`), selected database, `SET` settings, active roles (`SET ROLE`),
 * temporary tables, and server-side prepared statements across sequential HTTP requests
 * carrying the same `session_id`.
 */

use crate::config::HttpSessionsConfig;
use coordinator::{Connection, Error, ErrorCode, SelectAccess, ServerContext};
use coordinator_cluster::NodeCoordinator;
use std::collections::HashMap;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::{Duration, Instant};

/** Maximum length of an HTTP `session_id` query parameter. */
pub(crate) const MAX_SESSION_ID_LEN: usize = 128;

/** How often the background reaper scans for expired idle HTTP sessions. */
const REAP_INTERVAL: Duration = Duration::from_secs(5);

enum SessionSlot {
    Idle(Connection),
    Busy,
}

struct SessionEntry {
    owner: String,
    timeout: Duration,
    expires_at: Instant,
    slot: SessionSlot,
}

/** Result of reserving a session slot before entering the blocking SQL worker. */
pub(crate) enum SessionReservation {
    /** An existing idle session was checked out and is ready to execute. */
    Existing {
        session_id: String,
        timeout: Duration,
        conn: Connection,
    },
    /** A brand-new session slot was reserved and must be opened on the blocking worker. */
    ReservedNew {
        session_id: String,
        timeout: Duration,
    },
}

/**
 * Validate a client-supplied HTTP `session_id`.
 *
 * # Errors
 *
 * Returns `INVALID_ARGUMENT` if `id` is empty, longer than 128 bytes, or contains
 * characters outside `[A-Za-z0-9._-]`.
 */
pub(crate) fn validate_session_id(id: &str) -> Result<(), Error> {
    if id.is_empty()
        || id.len() > MAX_SESSION_ID_LEN
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            format!(
                "HTTP session_id must be 1..={MAX_SESSION_ID_LEN} ASCII characters from [A-Za-z0-9._-]"
            ),
        ));
    }
    Ok(())
}

/**
 * Shared registry of stateful HTTP sessions bound to a single [`HttpServer`].
 */
pub(crate) struct HttpSessionStore {
    context: Arc<ServerContext>,
    nodes: Option<Arc<NodeCoordinator>>,
    config: RwLock<HttpSessionsConfig>,
    entries: Mutex<HashMap<String, SessionEntry>>,
    active_sessions: AtomicUsize,
}

impl HttpSessionStore {
    /** Create an empty session store backed by `context` and `config`. */
    pub(crate) fn new(
        context: Arc<ServerContext>,
        nodes: Option<Arc<NodeCoordinator>>,
        config: HttpSessionsConfig,
    ) -> Arc<Self> {
        Arc::new(Self {
            context,
            nodes,
            config: RwLock::new(config),
            entries: Mutex::new(HashMap::new()),
            active_sessions: AtomicUsize::new(0),
        })
    }

    /** Snapshot the current HTTP sessions configuration. */
    fn current_config(&self) -> HttpSessionsConfig {
        self.config
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /** Dynamically update HTTP session limits and timeouts for new sessions. */
    pub(crate) fn update_config(&self, config: HttpSessionsConfig) {
        *self.config.write().unwrap_or_else(PoisonError::into_inner) = config;
    }

    /** Number of currently tracked stateful HTTP sessions (lock-free atomic read). */
    pub(crate) fn active_count(&self) -> usize {
        self.active_sessions.load(Ordering::Relaxed)
    }

    /**
     * Validate and resolve an optional client-supplied `session_timeout` in seconds.
     *
     * # Errors
     *
     * Returns `INVALID_ARGUMENT` when `requested` is `0` or exceeds `max_timeout`.
     */
    pub(crate) fn resolve_timeout(&self, requested: Option<u64>) -> Result<Duration, Error> {
        let cfg = self.current_config();
        match requested {
            None => Ok(Duration::from_secs(cfg.default_timeout)),
            Some(0) => Err(Error::new(
                ErrorCode::InvalidArgument,
                "HTTP session_timeout must be a positive number of seconds",
            )),
            Some(seconds) if seconds > cfg.max_timeout => Err(Error::new(
                ErrorCode::InvalidArgument,
                format!(
                    "HTTP session_timeout ({seconds}s) exceeds maximum allowed ({}s)",
                    cfg.max_timeout
                ),
            )),
            Some(seconds) => Ok(Duration::from_secs(seconds)),
        }
    }

    /**
     * Check out an existing idle session or reserve a new slot without performing blocking I/O.
     *
     * Any opportunistically expired idle connections are returned alongside the reservation
     * so callers can drop them off the async reactor.
     *
     * # Errors
     *
     * * `ACCESS_DENIED` if the session belongs to another authenticated user.
     * * `INVALID_TRANSACTION_STATE` if the session is locked by another in-flight request,
     *   or if `session_check` is `true` and the session does not exist or has expired.
     * * `TOO_MANY_CONNECTIONS` if `max_sessions` has been reached.
     */
    pub(crate) fn reserve(
        self: &Arc<Self>,
        session_id: &str,
        owner: &str,
        requested_timeout: Option<u64>,
        session_check: bool,
    ) -> Result<(SessionReservation, Vec<Connection>), Error> {
        let cfg = self.current_config();
        let explicit_timeout = match requested_timeout {
            Some(seconds) => Some(self.resolve_timeout(Some(seconds))?),
            None => None,
        };
        let default_timeout = Duration::from_secs(cfg.default_timeout);
        let now = Instant::now();

        let mut map = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        let expired = collect_expired_locked(&mut map, now);
        self.active_sessions.store(map.len(), Ordering::Relaxed);

        if let Some(entry) = map.get_mut(session_id) {
            if entry.owner != owner {
                drop(map);
                self.drop_connections_detached(expired);
                return Err(Error::new(
                    ErrorCode::AccessDenied,
                    "HTTP session belongs to another user",
                ));
            }
            match std::mem::replace(&mut entry.slot, SessionSlot::Busy) {
                SessionSlot::Idle(conn) => {
                    if let Some(timeout) = explicit_timeout {
                        entry.timeout = timeout;
                    }
                    let effective_timeout = entry.timeout;
                    entry.expires_at = now + effective_timeout;
                    return Ok((
                        SessionReservation::Existing {
                            session_id: session_id.to_owned(),
                            timeout: effective_timeout,
                            conn,
                        },
                        expired,
                    ));
                }
                SessionSlot::Busy => {
                    entry.slot = SessionSlot::Busy;
                    drop(map);
                    self.drop_connections_detached(expired);
                    return Err(Error::new(
                        ErrorCode::InvalidTransactionState,
                        format!(
                            "HTTP session '{session_id}' is currently in use by another request"
                        ),
                    ));
                }
            }
        }

        if session_check {
            drop(map);
            self.drop_connections_detached(expired);
            return Err(Error::new(
                ErrorCode::InvalidTransactionState,
                format!("HTTP session '{session_id}' does not exist or has expired"),
            ));
        }

        if map.len() >= cfg.max_sessions {
            drop(map);
            self.drop_connections_detached(expired);
            return Err(Error::new(
                ErrorCode::TooManyConnections,
                format!(
                    "Too many simultaneous HTTP sessions. Maximum: {}",
                    cfg.max_sessions
                ),
            ));
        }

        let effective_timeout = explicit_timeout.unwrap_or(default_timeout);
        map.insert(
            session_id.to_owned(),
            SessionEntry {
                owner: owner.to_owned(),
                timeout: effective_timeout,
                expires_at: now + effective_timeout,
                slot: SessionSlot::Busy,
            },
        );
        self.active_sessions.store(map.len(), Ordering::Relaxed);
        Ok((
            SessionReservation::ReservedNew {
                session_id: session_id.to_owned(),
                timeout: effective_timeout,
            },
            expired,
        ))
    }

    /**
     * Materialize a [`SessionReservation`] into an active [`CheckedOutSession`] on a blocking
     * worker thread.
     *
     * If opening a new [`Connection`] or selecting `database` fails, the reserved slot is
     * removed automatically so the session ID is not left stuck in `Busy`.
     */
    pub(crate) fn activate(
        self: &Arc<Self>,
        reservation: SessionReservation,
        owner: &str,
        database: Option<&str>,
        access: Arc<dyn SelectAccess>,
    ) -> Result<CheckedOutSession, Error> {
        match reservation {
            SessionReservation::Existing {
                session_id,
                timeout,
                mut conn,
            } => {
                // Owner was bound at `ReservedNew` creation and verified by `reserve()`;
                // do not call `conn.set_user(owner)` here because it resets `SET ROLE` state.
                conn.set_select_access(access);
                if let Some(target_db) = database
                    && conn.current_database() != target_db
                    && !conn.is_tx_aborted()
                {
                    let switch = conn.execute(&format!(
                        "USE {}",
                        coordinator_sql::quote_identifier(target_db)
                    ));
                    if let Err(error) = switch {
                        // Return the session cleanly before reporting the USE error.
                        self.checkin_internal(&session_id, timeout, conn);
                        return Err(error);
                    }
                }
                Ok(CheckedOutSession {
                    store: Arc::clone(self),
                    session_id,
                    timeout,
                    conn: Some(conn),
                })
            }
            SessionReservation::ReservedNew {
                session_id,
                timeout,
            } => {
                let opened = (|| -> Result<Connection, Error> {
                    let mut conn = Connection::open_with_context(&self.context)?;
                    conn.set_user(owner);
                    conn.set_select_access(access);
                    if let Some(target_db) = database
                        && target_db != "default"
                    {
                        conn.execute(&format!(
                            "USE {}",
                            coordinator_sql::quote_identifier(target_db)
                        ))?;
                    }
                    Ok(conn)
                })();
                match opened {
                    Ok(conn) => Ok(CheckedOutSession {
                        store: Arc::clone(self),
                        session_id,
                        timeout,
                        conn: Some(conn),
                    }),
                    Err(error) => {
                        self.remove_entry(&session_id);
                        Err(error)
                    }
                }
            }
        }
    }

    /**
     * Explicitly close an idle session, returning its [`Connection`] for blocking cleanup.
     *
     * Idempotent when `session_id` does not exist or has already expired.
     *
     * # Errors
     *
     * * `ACCESS_DENIED` if the session belongs to another authenticated user.
     * * `INVALID_TRANSACTION_STATE` if the session is currently executing a request.
     */
    pub(crate) fn close(
        self: &Arc<Self>,
        session_id: &str,
        owner: &str,
    ) -> Result<Vec<Connection>, Error> {
        let now = Instant::now();
        let mut map = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        let mut to_drop = collect_expired_locked(&mut map, now);
        self.active_sessions.store(map.len(), Ordering::Relaxed);

        if let Some(entry) = map.get(session_id) {
            if entry.owner != owner {
                drop(map);
                self.drop_connections_detached(to_drop);
                return Err(Error::new(
                    ErrorCode::AccessDenied,
                    "HTTP session belongs to another user",
                ));
            }
            if matches!(entry.slot, SessionSlot::Busy) {
                drop(map);
                self.drop_connections_detached(to_drop);
                return Err(Error::new(
                    ErrorCode::InvalidTransactionState,
                    format!("HTTP session '{session_id}' is currently in use by another request"),
                ));
            }
            if let Some(removed) = map.remove(session_id)
                && let SessionSlot::Idle(conn) = removed.slot
            {
                to_drop.push(conn);
            }
            self.active_sessions.store(map.len(), Ordering::Relaxed);
        }
        Ok(to_drop)
    }

    /** Return or remove a reservation that was never dispatched to a worker. */
    pub(crate) fn release_unused(&self, reservation: SessionReservation) {
        match reservation {
            SessionReservation::Existing {
                session_id,
                timeout,
                conn,
            } => self.checkin_internal(&session_id, timeout, conn),
            SessionReservation::ReservedNew { session_id, .. } => {
                self.remove_entry(&session_id);
            }
        }
    }

    /** Collect expired idle sessions for cleanup by the background reaper task. */
    pub(crate) fn take_expired(&self) -> Vec<Connection> {
        let now = Instant::now();
        let mut map = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        let expired = collect_expired_locked(&mut map, now);
        self.active_sessions.store(map.len(), Ordering::Relaxed);
        expired
    }

    /** Drain all idle sessions during server shutdown. */
    pub(crate) fn drain_all(&self) -> Vec<Connection> {
        let mut map = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        let mut to_drop = Vec::new();
        for (_, entry) in map.drain() {
            if let SessionSlot::Idle(conn) = entry.slot {
                to_drop.push(conn);
            }
        }
        self.active_sessions.store(0, Ordering::Relaxed);
        to_drop
    }

    /** Abort any active distributed transaction and drop every connection in `connections`. */
    pub(crate) fn cleanup_connections(&self, connections: Vec<Connection>) {
        for mut conn in connections {
            self.cleanup_single(&mut conn);
            drop(conn);
        }
    }

    /** Spawn a periodic Tokio task that reaps expired idle HTTP sessions until stopped. */
    pub(crate) fn start_reaper(
        self: &Arc<Self>,
        handle: &tokio::runtime::Handle,
        mut shutdown: tokio::sync::oneshot::Receiver<()>,
    ) {
        let store = Arc::clone(self);
        handle.spawn(async move {
            let mut ticker = tokio::time::interval(REAP_INTERVAL);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = &mut shutdown => break,
                    _ = ticker.tick() => {
                        let expired = store.take_expired();
                        if !expired.is_empty() {
                            let cleanup_store = Arc::clone(&store);
                            let _ = tokio::task::spawn_blocking(move || {
                                cleanup_store.cleanup_connections(expired);
                            })
                            .await;
                        }
                    }
                }
            }
            let remaining = store.drain_all();
            if !remaining.is_empty() {
                let cleanup_store = Arc::clone(&store);
                let _ = tokio::task::spawn_blocking(move || {
                    cleanup_store.cleanup_connections(remaining);
                })
                .await;
            }
        });
    }

    fn checkin_internal(&self, session_id: &str, timeout: Duration, conn: Connection) {
        let now = Instant::now();
        let mut map = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(entry) = map.get_mut(session_id) {
            entry.timeout = timeout;
            entry.expires_at = now + timeout;
            entry.slot = SessionSlot::Idle(conn);
        } else {
            drop(map);
            let mut conn = conn;
            self.cleanup_single(&mut conn);
            drop(conn);
        }
    }

    fn remove_entry(&self, session_id: &str) {
        let mut map = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        map.remove(session_id);
        self.active_sessions.store(map.len(), Ordering::Relaxed);
    }

    fn cleanup_single(&self, conn: &mut Connection) {
        if let Some(gtx_id) = conn.active_dtx_id() {
            conn.abort_prepared_tx();
            conn.set_active_dtx_id(None);
            if let Some(nodes) = self.nodes.as_ref() {
                nodes.abort_distributed_tx(gtx_id);
            }
        }
    }

    fn drop_connections_detached(self: &Arc<Self>, connections: Vec<Connection>) {
        if connections.is_empty() {
            return;
        }
        let store = Arc::clone(self);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn_blocking(move || store.cleanup_connections(connections));
        } else {
            store.cleanup_connections(connections);
        }
    }
}

fn collect_expired_locked(
    map: &mut HashMap<String, SessionEntry>,
    now: Instant,
) -> Vec<Connection> {
    let expired_ids: Vec<String> = map
        .iter()
        .filter(|(_, entry)| matches!(entry.slot, SessionSlot::Idle(_)) && now >= entry.expires_at)
        .map(|(id, _)| id.clone())
        .collect();
    let mut dropped = Vec::with_capacity(expired_ids.len());
    for id in expired_ids {
        if let Some(entry) = map.remove(&id)
            && let SessionSlot::Idle(conn) = entry.slot
        {
            dropped.push(conn);
        }
    }
    dropped
}

/**
 * RAII guard owning a checked-out stateful HTTP session [`Connection`].
 *
 * Call [`checkin`](Self::checkin) after query execution finishes (before signalling HTTP EOF)
 * to return the session to the pool. Dropping without calling `checkin` (for example on a
 * worker panic) removes the session and rolls back any uncommitted transaction cleanly.
 */
pub(crate) struct CheckedOutSession {
    store: Arc<HttpSessionStore>,
    session_id: String,
    timeout: Duration,
    conn: Option<Connection>,
}

impl CheckedOutSession {
    /** Return the session's [`Connection`] to the idle pool and slide its expiry deadline. */
    pub(crate) fn checkin(mut self) {
        if let Some(conn) = self.conn.take() {
            self.store
                .checkin_internal(&self.session_id, self.timeout, conn);
        }
    }
}

impl Deref for CheckedOutSession {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        self.conn
            .as_ref()
            .expect("checked-out HTTP session connection is present")
    }
}

impl DerefMut for CheckedOutSession {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.conn
            .as_mut()
            .expect("checked-out HTTP session connection is present")
    }
}

impl Drop for CheckedOutSession {
    fn drop(&mut self) {
        if let Some(mut conn) = self.conn.take() {
            self.store.remove_entry(&self.session_id);
            self.store.cleanup_single(&mut conn);
            drop(conn);
        }
    }
}

const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<SessionReservation>();
    assert_send::<CheckedOutSession>();
};

#[cfg(test)]
mod tests {
    use super::*;
    use coordinator::Value;

    #[test]
    fn set_role_persists_across_existing_session_checkouts() {
        let mut bootstrap = Connection::open_in_memory().unwrap();
        bootstrap
            .execute(
                "CREATE TABLE default.t_wide (id Int64) ENGINE = MemoryStore;
                 CREATE TABLE default.t_narrow (id Int64) ENGINE = MemoryStore;
                 CREATE USER admin WITH PASSWORD 'admin-pw' ADMIN;",
            )
            .unwrap();
        bootstrap.set_user("admin");
        bootstrap
            .execute(
                "CREATE ROLE r_wide;
                 CREATE ROLE r_narrow;
                 GRANT SELECT ON default.t_wide TO r_wide;
                 GRANT SELECT ON default.t_narrow TO r_narrow;
                 CREATE USER alice WITH PASSWORD 'alice-pw';
                 GRANT r_wide, r_narrow TO alice;",
            )
            .unwrap();

        let context = Arc::new(bootstrap.server_context().unwrap());
        let access: Arc<dyn SelectAccess> = context.access_store();
        let store =
            HttpSessionStore::new(Arc::clone(&context), None, HttpSessionsConfig::default());

        // Request 1: new session starts with all roles active, then narrows to `r_narrow`.
        let (res1, _) = store.reserve("s-role", "alice", None, false).unwrap();
        let mut s1 = store
            .activate(res1, "alice", None, Arc::clone(&access))
            .unwrap();
        assert_eq!(
            s1.query("SELECT count() FROM default.t_wide").unwrap().rows[0][0],
            Value::UInt64(0)
        );
        s1.execute("SET ROLE r_narrow").unwrap();
        s1.checkin();

        // Request 2: checking out the existing session must keep `r_narrow` active instead of
        // resetting roles back to ALL.
        let (res2, _) = store.reserve("s-role", "alice", None, true).unwrap();
        let mut s2 = store
            .activate(res2, "alice", None, Arc::clone(&access))
            .unwrap();
        assert_eq!(
            s2.query("SELECT current_roles()").unwrap().rows[0][0],
            Value::Array(vec![Value::string("r_narrow")].into())
        );
        assert_eq!(
            s2.query("SELECT count() FROM default.t_narrow")
                .unwrap()
                .rows[0][0],
            Value::UInt64(0)
        );
        assert_eq!(
            s2.query("SELECT count() FROM default.t_wide")
                .unwrap_err()
                .error_code(),
            ErrorCode::AccessDenied
        );
        s2.execute("SET ROLE NONE").unwrap();
        s2.checkin();

        // Request 3: `SET ROLE NONE` must likewise survive into the next request.
        let (res3, _) = store.reserve("s-role", "alice", None, true).unwrap();
        let mut s3 = store.activate(res3, "alice", None, access).unwrap();
        assert_eq!(
            s3.query("SELECT current_roles()").unwrap().rows[0][0],
            Value::Array(Vec::new().into())
        );
        assert_eq!(
            s3.query("SELECT count() FROM default.t_narrow")
                .unwrap_err()
                .error_code(),
            ErrorCode::AccessDenied
        );
        assert_eq!(
            s3.query("SELECT count() FROM default.t_wide")
                .unwrap_err()
                .error_code(),
            ErrorCode::AccessDenied
        );
        s3.checkin();
    }
}
