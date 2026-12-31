/*!
 * The process-wide registry behind `system.client_connections`. A session owns a guard from
 * its successful HELLO until disconnect; a query owns a second guard that marks only
 * that session active. Snapshots clone the rows under a short read lock and never hold
 * it while SQL executes or a system-table scan materializes values.
 */

use crate::log::QueryId;
use crate::protocol::ClientMetadata;
use coordinator::{ClientInfo, ConnectionSource, INTERFACE_HTTP, INTERFACE_TCP, SystemConnection};
use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

/** The open client connections of one `coordinatordb serve` process. */
pub(crate) struct Connections {
    /** Whether registration and per-query updates are enabled. */
    enabled: AtomicBool,
    /** Current rows by their random connection UUID. */
    rows: RwLock<BTreeMap<u128, SystemConnection>>,
}

impl Connections {
    /** Create a registry; a disabled one returns no rows and does no per-query work. */
    pub(crate) fn new(enabled: bool) -> Arc<Self> {
        Arc::new(Self {
            enabled: AtomicBool::new(enabled),
            rows: RwLock::new(BTreeMap::new()),
        })
    }

    /** Whether per-connection tracking (`collect_connections`) is enabled. */
    pub(crate) fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    /** Dynamically enable or disable connection collection on hot config reload. */
    pub(crate) fn set_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Ordering::Release);
    }

    /**
     * Register a native session after its successful HELLO. `connected_time` is captured
     * at `accept`, before the handshake. The returned guard removes the row on drop;
     * `None` means collection is disabled.
     */
    pub(crate) fn register(
        self: &Arc<Self>,
        peer: SocketAddr,
        local: SocketAddr,
        client_name: &str,
        client_version: &str,
        user: &str,
        connected_time: u64,
    ) -> Option<ConnectionGuard> {
        self.register_row(
            peer,
            local,
            "TCP",
            user,
            (client_name, client_version),
            connected_time,
        )
    }

    /** Register one HTTP request until its response finishes. */
    pub(crate) fn register_http(
        self: &Arc<Self>,
        peer: SocketAddr,
        local: SocketAddr,
        user: &str,
        connected_time: u64,
    ) -> Option<ConnectionGuard> {
        self.register_row(peer, local, "HTTP", user, ("", ""), connected_time)
    }

    /** Add a row with the connection identity shared by TCP and HTTP. */
    fn register_row(
        self: &Arc<Self>,
        peer: SocketAddr,
        local: SocketAddr,
        protocol: &str,
        user: &str,
        client: (&str, &str),
        connected_time: u64,
    ) -> Option<ConnectionGuard> {
        if !self.is_enabled() {
            return None;
        }
        let id = QueryId::random().bits();
        let address = match peer.ip() {
            IpAddr::V4(address) => address.to_ipv6_mapped(),
            IpAddr::V6(address) => address,
        };
        let (client_name, client_version) = client;
        let (major, minor, patch) = version_numbers(client_version);
        let row = SystemConnection {
            connection_id: id,
            protocol: protocol.into(),
            client_address: u128::from_be_bytes(address.octets()),
            client_port: peer.port(),
            server_port: local.port(),
            user: user.into(),
            query_id: String::new(),
            client_name: client_name.into(),
            client_version_major: major,
            client_version_minor: minor,
            client_version_patch: patch,
            connected_time,
            last_query_time: None,
        };
        self.rows
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id, row);
        Some(ConnectionGuard {
            connections: Arc::clone(self),
            id,
        })
    }
}

impl ConnectionSource for Connections {
    fn snapshot(&self) -> Vec<SystemConnection> {
        if !self.is_enabled() {
            return Vec::new();
        }
        self.rows
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect()
    }
}

/** A registered session; dropping it removes the connection from every later snapshot. */
pub(crate) struct ConnectionGuard {
    connections: Arc<Connections>,
    id: u128,
}

impl ConnectionGuard {
    /** Unique UUIDv4 bits identifying this connection in `system.client_connections`. */
    pub(crate) fn id(&self) -> u128 {
        self.id
    }

    /** Mark this session active with `query_id` until the returned owned guard is dropped. */
    pub(crate) fn start_query(&self, query_id: QueryId) -> QueryGuard {
        let mut rows = self
            .connections
            .rows
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(row) = rows.get_mut(&self.id) {
            row.query_id = query_id.to_string();
            row.last_query_time = Some(unix_seconds());
        }
        drop(rows);
        QueryGuard {
            connections: Arc::clone(&self.connections),
            id: self.id,
        }
    }
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.connections
            .rows
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.id);
    }
}

/** The active-query state of one registered session. */
pub(crate) struct QueryGuard {
    connections: Arc<Connections>,
    id: u128,
}

impl Drop for QueryGuard {
    fn drop(&mut self) {
        let mut rows = self
            .connections
            .rows
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(row) = rows.get_mut(&self.id) {
            row.query_id.clear();
        }
    }
}

/** Client metadata shared by every query of one native session. */
pub(crate) fn client_info(
    peer: SocketAddr,
    _local: SocketAddr,
    client_name: &str,
    client_version: &str,
    user: &str,
    metadata: ClientMetadata<'_>,
) -> ClientInfo {
    let address = match peer.ip() {
        IpAddr::V4(address) => address.to_ipv6_mapped(),
        IpAddr::V6(address) => address,
    };
    let address = u128::from_be_bytes(address.octets());
    let (major, minor, patch) = version_numbers(client_version);
    ClientInfo {
        user: user.into(),
        address,
        port: peer.port(),
        initial_user: user.into(),
        initial_address: address,
        initial_port: peer.port(),
        interface: INTERFACE_TCP,
        os_user: metadata.os_user.into(),
        client_hostname: metadata.client_hostname.into(),
        client_agent: metadata.client_agent.into(),
        client_revision: metadata.client_revision,
        client_name: client_name.into(),
        client_version_major: major,
        client_version_minor: minor,
        client_version_patch: patch,
        ..ClientInfo::default()
    }
}

/**
 * Build HTTP request metadata for `system.running_queries`.
 * The address comes only from the socket peer; forwarding headers are deliberately ignored.
 */
pub(crate) fn http_client_info(
    peer: SocketAddr,
    _local: SocketAddr,
    user: &str,
    method: i64,
    user_agent: &str,
) -> ClientInfo {
    let address = match peer.ip() {
        IpAddr::V4(address) => address.to_ipv6_mapped(),
        IpAddr::V6(address) => address,
    };
    let address = u128::from_be_bytes(address.octets());
    ClientInfo {
        user: user.into(),
        address,
        port: peer.port(),
        initial_user: user.into(),
        initial_address: address,
        initial_port: peer.port(),
        interface: INTERFACE_HTTP,
        http_method: method,
        http_user_agent: user_agent.into(),
        ..ClientInfo::default()
    }
}

/** The current wall-clock time in the `DateTime` representation of the system table. */
pub(crate) fn unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/** The numeric major, minor and patch components of a semver release. */
fn version_numbers(version: &str) -> (u64, u64, u64) {
    let mut components = version.splitn(3, '.');
    let number = |text: Option<&str>| text.and_then(|text| text.parse::<u64>().ok()).unwrap_or(0);
    let major = number(components.next());
    let minor = number(components.next());
    let patch = components
        .next()
        .and_then(|text| {
            text.split(['-', '+'])
                .next()
                .and_then(|number| number.parse::<u64>().ok())
        })
        .unwrap_or(0);
    (major, minor, patch)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_session_and_its_query_own_the_registry_state() {
        let registry = Connections::new(true);
        let peer: SocketAddr = "127.0.0.1:51234".parse().unwrap();
        let local: SocketAddr = "127.0.0.1:24700".parse().unwrap();
        let session = registry
            .register(peer, local, "test-client", "26.8.1-test", "default", 100)
            .expect("enabled registration");
        let snapshot = registry.snapshot();
        assert_eq!(snapshot.len(), 1);
        let row = &snapshot[0];
        assert_ne!(row.connection_id, 0);
        assert_eq!((row.connection_id >> 76) & 0xF, 4);
        assert_eq!((row.connection_id >> 62) & 0x3, 0x2);
        assert_eq!(row.protocol, "TCP");
        assert_eq!(row.client_address, 0xffff_7f00_0001);
        assert_eq!(row.client_port, 51234);
        assert_eq!(row.server_port, 24700);
        assert_eq!(row.user, "default");
        assert!(row.query_id.is_empty());
        assert_eq!(row.client_name, "test-client");
        assert_eq!(
            (
                row.client_version_major,
                row.client_version_minor,
                row.client_version_patch,
            ),
            (26, 8, 1)
        );
        assert_eq!(row.connected_time, 100);
        assert_eq!(row.last_query_time, None);

        let query = QueryId::random();
        let last_query_time = {
            let _active = session.start_query(query);
            let snapshot = registry.snapshot();
            assert_eq!(snapshot[0].query_id, query.to_string());
            snapshot[0].last_query_time.expect("query start time")
        };
        assert!(registry.snapshot()[0].query_id.is_empty());
        assert_eq!(
            registry.snapshot()[0].last_query_time,
            Some(last_query_time)
        );

        drop(session);
        assert!(registry.snapshot().is_empty());
        assert!(Connections::new(false).snapshot().is_empty());
        assert!(
            Connections::new(false)
                .register(peer, local, "test-client", "1.2.3", "default", 100)
                .is_none()
        );
    }

    #[test]
    fn http_metadata_uses_authenticated_identity_and_socket_peer() {
        let registry = Connections::new(true);
        let peer: SocketAddr = "127.0.0.1:51235".parse().unwrap();
        let local: SocketAddr = "127.0.0.1:24702".parse().unwrap();
        let session = registry.register_http(peer, local, "alice", 200).unwrap();
        let row = &registry.snapshot()[0];
        assert_eq!(row.protocol, "HTTP");
        assert_eq!(row.user, "alice");
        assert_eq!(row.client_address, 0xffff_7f00_0001);
        assert_eq!((row.client_port, row.server_port), (51235, 24702));
        let client = http_client_info(peer, local, "alice", 1, "test-agent");
        assert_eq!(client.interface, INTERFACE_HTTP);
        assert_eq!(
            (client.user.as_str(), client.initial_user.as_str()),
            ("alice", "alice")
        );
        assert_eq!((client.address, client.port), (0xffff_7f00_0001, 51235));
        assert_eq!(
            (client.http_method, client.http_user_agent.as_str()),
            (1, "test-agent")
        );
        assert!(client.forwarded_for.is_empty());
        drop(session);
        assert!(registry.snapshot().is_empty());
    }

    #[test]
    fn client_versions_use_numeric_components() {
        assert_eq!(version_numbers("26.8.1"), (26, 8, 1));
        assert_eq!(version_numbers("0.0.1-test"), (0, 0, 1));
        assert_eq!(version_numbers("1.2.3+build"), (1, 2, 3));
        assert_eq!(version_numbers("1.2"), (1, 2, 0));
        assert_eq!(version_numbers("bad.8.x"), (0, 8, 0));
    }
}
