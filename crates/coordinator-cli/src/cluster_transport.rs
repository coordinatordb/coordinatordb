/*!
 * Async native TCP/TLS transport, per-node secret authentication, and local session adapter
 * bridging `coordinator-cli` to [`coordinator_cluster`].
 *
 * All inter-shard RPCs, multi-shard fan-outs, merged streaming scans, and MPP Shuffle
 * peer-to-peer block pushes run asynchronously on the server's shared Tokio I/O runtime
 * without spawning per-shard or per-query OS threads.
 */

mod conn;
mod local;
mod node_transport;
mod pool;
mod streams;
mod transport;

#[cfg(test)]
mod tests;

pub(crate) use conn::connect_endpoint_stream;
pub(crate) use local::{
    ConnectionLocalExecutor, ServerDiskProbe, run_connection_shard_backup,
    run_connection_shard_restore,
};
pub(crate) use transport::NativeNodeTransport;

use crate::log::{Level, Logger};
use coordinator_cluster::{ClusterLogHook, ClusterLogLevel};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use subtle::ConstantTimeEq;

/** Synthetic username sent in `HELLO` when authenticating with a node's personal `<secret>`. */
pub(crate) const NODE_AUTH_USER: &str = "__node__";

/** Maximum idle TCP connections retained per remote node in [`NativeNodeTransport`]. */
const MAX_POOL_PER_NODE: usize = 32;

/** Bounded in-flight block buffer per single-shard remote result stream. */
const RESULT_STREAM_CHANNEL_CAPACITY: usize = 4;

/** Bounded in-flight block buffer per peer-to-peer shuffle push sink. */
const SHUFFLE_PUSH_CHANNEL_CAPACITY: usize = 4;

/** Compute the SHA-256 digest of a server's personal `<self><secret>` key. */
pub(crate) fn hash_node_secret(secret: &str) -> [u8; 32] {
    Sha256::digest(secret.as_bytes()).into()
}

/** Verify a candidate node secret against its precomputed digest in constant time. */
pub(crate) fn verify_node_secret(expected: &[u8; 32], provided: &str) -> bool {
    let actual = Sha256::digest(provided.as_bytes());
    expected.as_slice().ct_eq(actual.as_slice()).into()
}

/** Logger bridge forwarding [`coordinator_cluster`] events into the server logger. */
pub(crate) fn cluster_log_hook() -> ClusterLogHook {
    const LOGGER: Logger = Logger::new("NodeCoordinator");
    Arc::new(|level, message| {
        let log_level = match level {
            ClusterLogLevel::Debug => Level::Debug,
            ClusterLogLevel::Warning => Level::Warning,
        };
        LOGGER.write(log_level, None, format_args!("{message}"));
    })
}
